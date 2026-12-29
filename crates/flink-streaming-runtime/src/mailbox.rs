//! Single-consumer mailbox. Smaller numbers have precedence, including during yields.
use parking_lot::{Condvar, Mutex};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Weak},
    thread::{self, ThreadId},
};

pub type Mail = Box<dyn FnOnce() -> Result<()> + Send>;
pub const CONTROL_PRIORITY: i32 = i32::MIN;
pub const DEFAULT_PRIORITY: i32 = i32::MAX;

pub trait MailboxExecutor: Send + Sync {
    fn execute(&self, command: Mail) -> Result<()>;
    fn try_yield(&self) -> Result<bool>;
    fn should_interrupt(&self) -> bool;

    /// Execute one eligible mail, waiting for a submission if necessary.
    fn yield_mail(&self) -> Result<()> {
        while !self.try_yield()? {
            thread::yield_now();
        }
        Ok(())
    }
}

pub trait MailboxDefaultAction {
    fn run_default_action(&mut self, controller: &MailboxProcessor) -> Result<()>;
}
impl<F: FnMut(&MailboxProcessor) -> Result<()>> MailboxDefaultAction for F {
    fn run_default_action(&mut self, controller: &MailboxProcessor) -> Result<()> {
        self(controller)
    }
}

#[derive(Default)]
struct Queue {
    mails: BTreeMap<i32, VecDeque<Mail>>,
    len: usize,
    quiesced: bool,
    completed: bool,
    suspension: Option<Arc<()>>,
}

impl Queue {
    fn eligible(&self, priority: i32) -> bool {
        self.mails
            .first_key_value()
            .is_some_and(|(&p, _)| p <= priority)
    }
}

struct Mailbox {
    owner: ThreadId,
    queue: Mutex<Queue>,
    ready: Condvar,
}

impl Mailbox {
    fn check_owner(&self) -> Result<()> {
        if self.owner != thread::current().id() {
            return Err(RhError::new(
                ErrorCode::Internal,
                "mailbox must run on owner thread",
            ));
        }
        Ok(())
    }

    fn run_one(&self, priority: i32, wait: bool) -> Result<bool> {
        self.check_owner()?;
        let mut queue = self.queue.lock();
        while !queue.eligible(priority) {
            if !wait || queue.quiesced || queue.completed {
                return Ok(false);
            }
            self.ready.wait(&mut queue);
        }
        let mut entry = queue.mails.first_entry().expect("eligible priority");
        let mail = entry
            .get_mut()
            .pop_front()
            .expect("non-empty priority queue");
        if entry.get().is_empty() {
            entry.remove();
        }
        queue.len -= 1;
        drop(queue);
        mail()?;
        Ok(true)
    }
}

struct PriorityExecutor {
    mailbox: Arc<Mailbox>,
    priority: i32,
}

impl MailboxExecutor for PriorityExecutor {
    fn execute(&self, command: Mail) -> Result<()> {
        let mut queue = self.mailbox.queue.lock();
        if queue.quiesced {
            return Err(RhError::new(ErrorCode::Cancelled, "closed mailbox"));
        }
        queue
            .mails
            .entry(self.priority)
            .or_default()
            .push_back(command);
        queue.len += 1;
        self.mailbox.ready.notify_one();
        Ok(())
    }
    fn try_yield(&self) -> Result<bool> {
        self.mailbox.run_one(self.priority, false)
    }
    fn yield_mail(&self) -> Result<()> {
        if !self.mailbox.run_one(self.priority, true)? {
            return Err(RhError::new(
                ErrorCode::Cancelled,
                "mailbox stopped during yield",
            ));
        }
        Ok(())
    }
    fn should_interrupt(&self) -> bool {
        self.mailbox.queue.lock().eligible(self.priority)
    }
}

/// A stale or repeated resume must never wake a later suspension.
#[derive(Clone)]
pub struct Suspension {
    mailbox: Weak<Mailbox>,
    token: Arc<()>,
}

impl Suspension {
    pub fn resume(&self) {
        if let Some(mailbox) = self.mailbox.upgrade() {
            let mut queue = mailbox.queue.lock();
            if queue
                .suspension
                .as_ref()
                .is_some_and(|t| Arc::ptr_eq(t, &self.token))
            {
                queue.suspension = None;
                mailbox.ready.notify_one();
            }
        }
    }
}

pub struct MailboxProcessor {
    mailbox: Arc<Mailbox>,
    default_action: Mutex<Option<Box<dyn MailboxDefaultAction + Send>>>,
}

impl Default for MailboxProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl MailboxProcessor {
    pub fn new() -> Self {
        Self {
            mailbox: Arc::new(Mailbox {
                owner: thread::current().id(),
                queue: Mutex::default(),
                ready: Condvar::new(),
            }),
            default_action: Mutex::new(None),
        }
    }

    pub fn with_default_action(action: impl MailboxDefaultAction + Send + 'static) -> Self {
        let processor = Self::new();
        *processor.default_action.lock() = Some(Box::new(action));
        processor
    }

    pub fn executor(&self, priority: i32) -> Arc<dyn MailboxExecutor> {
        Arc::new(PriorityExecutor {
            mailbox: self.mailbox.clone(),
            priority,
        })
    }
    pub fn suspend_default_action(&self) -> Result<Suspension> {
        self.mailbox.check_owner()?;
        let mut queue = self.mailbox.queue.lock();
        if queue.suspension.is_some() || queue.completed || queue.quiesced {
            return Err(RhError::new(
                ErrorCode::Internal,
                "default action unavailable",
            ));
        }
        let token = Arc::new(());
        queue.suspension = Some(token.clone());
        Ok(Suspension {
            mailbox: Arc::downgrade(&self.mailbox),
            token,
        })
    }
    pub fn is_default_action_available(&self) -> bool {
        let queue = self.mailbox.queue.lock();
        !queue.completed && !queue.quiesced && queue.suspension.is_none()
    }
    pub fn all_actions_completed(&self) {
        self.mailbox.queue.lock().completed = true;
        self.mailbox.ready.notify_all();
    }
    pub fn run_mailbox_step(&self) -> Result<bool> {
        if self.try_yield()? {
            return Ok(true);
        }
        if self.is_default_action_available() {
            if let Some(mut guard) = self.default_action.try_lock() {
                if let Some(action) = guard.as_mut() {
                    action.run_default_action(self)?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    pub fn try_yield(&self) -> Result<bool> {
        self.mailbox.run_one(DEFAULT_PRIORITY, false)
    }
    pub fn yield_mail(&self) -> Result<()> {
        self.executor(DEFAULT_PRIORITY).yield_mail()
    }
    pub fn drain(&self) -> Result<()> {
        while self.try_yield()? {}
        Ok(())
    }
    pub fn run_mailbox_loop(&self) -> Result<()> {
        self.mailbox.check_owner()?;
        let mut guard = self
            .default_action
            .try_lock()
            .ok_or_else(|| RhError::new(ErrorCode::Internal, "recursive mailbox loop"))?;
        self.run_loop(
            guard
                .as_mut()
                .map(|a| &mut **a as &mut dyn MailboxDefaultAction),
        )
    }
    /// Allows the task's default action to borrow its operator for the duration of invoke.
    pub fn run_with_default_action(&self, mut action: impl MailboxDefaultAction) -> Result<()> {
        self.run_loop(Some(&mut action))
    }
    fn run_loop(&self, mut action: Option<&mut dyn MailboxDefaultAction>) -> Result<()> {
        self.mailbox.check_owner()?;
        loop {
            let mut queue = self.mailbox.queue.lock();
            while !queue.completed
                && !queue.quiesced
                && queue.len == 0
                && (action.is_none() || queue.suspension.is_some())
            {
                self.mailbox.ready.wait(&mut queue);
            }
            if queue.completed || (queue.quiesced && queue.len == 0) {
                return Ok(());
            }
            // Bound each batch so self-resubmitting mail cannot starve input.
            let batch = queue.len;
            drop(queue);
            for _ in 0..batch {
                if self.mailbox.queue.lock().completed || !self.try_yield()? {
                    break;
                }
            }
            if let Some(default) = action.as_mut() {
                if self.is_default_action_available() {
                    default.run_default_action(self)?;
                }
            }
        }
    }
    pub fn quiesce(&self) {
        self.mailbox.queue.lock().quiesced = true;
        self.mailbox.ready.notify_all();
    }
    pub fn close(&self) {
        self.quiesce();
    }
}

impl Drop for MailboxProcessor {
    fn drop(&mut self) {
        self.close();
        let pending = std::mem::take(&mut self.mailbox.queue.lock().mails);
        drop(pending);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn priority_fifo_and_yield_threshold() -> Result<()> {
        let mailbox = MailboxProcessor::new();
        let log = Arc::new(Mutex::new(Vec::new()));
        for (priority, n) in [(2, 0), (0, 1), (1, 2), (0, 3)] {
            let out = log.clone();
            mailbox.executor(priority).execute(Box::new(move || {
                out.lock().push(n);
                Ok(())
            }))?;
        }
        let high = mailbox.executor(0);
        assert!(high.should_interrupt());
        assert!(high.try_yield()?);
        assert!(high.try_yield()?);
        assert!(!high.should_interrupt());
        assert!(!high.try_yield()?);
        mailbox.close();
        mailbox.drain()?;
        assert_eq!(&*log.lock(), &[1, 3, 2, 0]);
        assert!(high.execute(Box::new(|| Ok(()))).is_err());
        assert!(high.yield_mail().is_err());
        Ok(())
    }

    #[test]
    fn suspension_is_idempotent_and_wakes_from_another_thread() -> Result<()> {
        let mut step = 0;
        let processor = MailboxProcessor::with_default_action(move |p: &MailboxProcessor| {
            step += 1;
            if step == 1 {
                let stale = p.suspend_default_action()?;
                assert!(p.suspend_default_action().is_err());
                stale.resume();
                let suspension = p.suspend_default_action()?;
                stale.resume();
                assert!(!p.is_default_action_available());
                thread::spawn(move || suspension.resume());
            } else {
                assert_eq!(step, 2);
                p.all_actions_completed();
            }
            Ok(())
        });
        processor.run_mailbox_loop()?;
        assert!(!processor.is_default_action_available());
        Ok(())
    }

    #[test]
    fn yield_waits_for_eligible_mail_and_checks_thread() -> Result<()> {
        let processor = MailboxProcessor::new();
        processor.executor(9).execute(Box::new(|| Ok(())))?;
        let executor = processor.executor(2);
        let worker = thread::spawn(move || {
            assert!(executor.try_yield().is_err());
            executor.execute(Box::new(|| Err(RhError::new(ErrorCode::State, "failure"))))
        });
        assert_eq!(
            processor.executor(3).yield_mail().unwrap_err().code,
            ErrorCode::State
        );
        worker.join().unwrap()?;
        assert!(processor.try_yield()?);
        Ok(())
    }
}
