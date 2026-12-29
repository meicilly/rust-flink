//! Small Linux binding to the MIT GSS-API. Load it on first use so existing
//! SIMPLE, TOKEN and HTTP clients have no new link or runtime dependency.
//! The ABI follows gssapi.h and the credential store in gssapi_ext.h.
use super::{
    auth_error, random_bytes, GssapiContext, GssapiContextProvider, GssapiStep, KerberosConfig,
    KerberosCredential,
};
use crate::{config_error, state_error};
use flink_filesystems::crypto::hex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    ffi::{c_char, c_int, c_void, CString},
    ptr::{null, null_mut},
    sync::OnceLock,
};

type Handle = *mut c_void;
type Status = u32;
type Minor = *mut Status;

#[repr(C)]
struct Oid {
    length: u32,
    elements: *const u8,
}

impl Oid {
    fn new(bytes: &'static [u8]) -> Self {
        Self {
            length: bytes.len() as u32,
            elements: bytes.as_ptr(),
        }
    }
}

#[repr(C)]
struct OidSet {
    count: usize,
    elements: *const Oid,
}

#[repr(C)]
struct KeyValue {
    key: *const c_char,
    value: *const c_char,
}

#[repr(C)]
struct Store {
    count: u32,
    elements: *const KeyValue,
}

#[repr(C)]
struct Buffer {
    length: usize,
    value: *const u8,
}

impl Default for Buffer {
    fn default() -> Self {
        Self {
            length: 0,
            value: null(),
        }
    }
}

impl Buffer {
    fn input(bytes: &[u8]) -> Self {
        Self {
            length: bytes.len(),
            value: bytes.as_ptr(),
        }
    }

    // Only for output buffers allocated by GSS. Copy before releasing, even
    // when a failed operation supplied a diagnostic output token.
    unsafe fn take(mut self, api: &Api) -> Vec<u8> {
        if self.value.is_null() {
            return Vec::new();
        }
        // SAFETY: the mechanism owns exactly length readable bytes until release.
        unsafe {
            let bytes = std::slice::from_raw_parts(self.value, self.length).to_vec();
            (api.gss_release_buffer)(&mut 0, &mut self);
            bytes
        }
    }
}

#[link(name = "dl")]
unsafe extern "C" {
    fn dlopen(name: *const c_char, flags: c_int) -> Handle;
    fn dlsym(handle: Handle, name: *const c_char) -> Handle;
}

macro_rules! gss_functions {
    ($( $name:ident($($arg:ty),*); )*) => {
        struct Api { $( $name: unsafe extern "C" fn($($arg),*) -> Status, )* }
        impl Api {
            fn load() -> Option<Self> {
                // SAFETY: constant C strings and RTLD_NOW. The single library
                // reference is retained for the lifetime of the function table.
                let handle = unsafe { dlopen(c"libgssapi_krb5.so.2".as_ptr(), 2) };
                if handle.is_null() { return None; }
                Some(Self {
                    $( $name: {
                        // SAFETY: symbol and signature are paired below using
                        // the MIT ABI. Linux dlsym returns a function address.
                        unsafe {
                            let ptr = dlsym(handle, concat!(stringify!($name), "\0").as_ptr().cast());
                            if ptr.is_null() { return None; }
                            std::mem::transmute::<Handle, unsafe extern "C" fn($($arg),*) -> Status>(ptr)
                        }
                    }, )*
                })
            }
        }
    };
}

gss_functions! {
    gss_import_name(Minor, *const Buffer, *const Oid, *mut Handle);
    gss_release_name(Minor, *mut Handle);
    gss_acquire_cred_from(Minor, Handle, u32, *const OidSet, c_int, *const Store, *mut Handle, *mut Handle, *mut u32);
    gss_release_cred(Minor, *mut Handle);
    gss_init_sec_context(Minor, Handle, *mut Handle, Handle, *const Oid, u32, u32, Handle,
                         *const Buffer, *mut Handle, *mut Buffer, *mut u32, *mut u32);
    gss_delete_sec_context(Minor, *mut Handle, *mut Buffer);
    gss_release_buffer(Minor, *mut Buffer);
    gss_wrap_size_limit(Minor, Handle, c_int, u32, u32, *mut u32);
    gss_wrap(Minor, Handle, c_int, u32, *const Buffer, *mut c_int, *mut Buffer);
    gss_unwrap(Minor, Handle, *const Buffer, *mut Buffer, *mut c_int, *mut u32);
}

// 1.2.840.113554.1.2.2 and its Kerberos principal name type (.1).
const KRB5: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02];
const PRINCIPAL: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02, 0x01];
const REQUIRED: u32 = 2 | 4 | 8 | 32; // mutual, replay, sequence, integrity
const CONF: u32 = 16;

fn check(major: Status, minor: Status) -> Result<()> {
    // This also rejects supplementary statuses such as a duplicate or gap.
    if major != 0 {
        return Err(RhError::new(
            ErrorCode::Rpc,
            format!("Kerberos GSSAPI failure ({major:#x}, {minor:#x})"),
        ));
    }
    Ok(())
}

/// Linux MIT Kerberos provider. Uses the configured client keytab or ticket
/// cache and the system's krb5.conf. Requires libgssapi_krb5.so.2 at runtime.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemGssapiProvider;

struct Context {
    api: &'static Api,
    client: Handle,
    server: Handle,
    cred: Handle,
    context: Handle,
    flags: u32,
}

// SAFETY: MIT Kerberos permits thread migration. A context has one owner,
// operations take &mut self, and none of the raw handles escape this module.
unsafe impl Send for Context {}

impl Drop for Context {
    fn drop(&mut self) {
        // SAFETY: every non-null handle came from the corresponding GSS
        // creator and is released once, including partially constructed state.
        unsafe {
            let mut minor = 0;
            if !self.context.is_null() {
                (self.api.gss_delete_sec_context)(&mut minor, &mut self.context, null_mut());
            }
            if !self.cred.is_null() {
                (self.api.gss_release_cred)(&mut minor, &mut self.cred);
            }
            for name in [&mut self.client, &mut self.server] {
                if !name.is_null() {
                    (self.api.gss_release_name)(&mut minor, name);
                }
            }
        }
    }
}

impl GssapiContextProvider for SystemGssapiProvider {
    fn create(&self, config: &KerberosConfig) -> Result<Box<dyn GssapiContext>> {
        static API: OnceLock<Option<Api>> = OnceLock::new();
        config.validate()?;
        let api = API
            .get_or_init(Api::load)
            .as_ref()
            .ok_or_else(|| state_error("MIT Kerberos GSSAPI unavailable"))?;
        let mut ctx = Context {
            api,
            client: null_mut(),
            server: null_mut(),
            cred: null_mut(),
            context: null_mut(),
            flags: 0,
        };
        let mut minor = 0;
        for (name, output) in [
            (&config.principal, &mut ctx.client),
            (&config.service_principal, &mut ctx.server),
        ] {
            let full = if name.contains('@') {
                name.clone()
            } else {
                format!("{name}@{}", config.realm)
            };
            // SAFETY: name and OID live through the call. Output is owned by ctx.
            let major = unsafe {
                (api.gss_import_name)(
                    &mut minor,
                    &Buffer::input(full.as_bytes()),
                    &Oid::new(PRINCIPAL),
                    output,
                )
            };
            check(major, minor)?;
        }
        let (cache, keytab) = match &config.credential {
            KerberosCredential::TicketCache(cache) => (cache.clone(), None),
            KerberosCredential::Keytab(path) => (
                format!("MEMORY:flink-{}", hex(&random_bytes::<16>()?)),
                Some(path),
            ),
            KerberosCredential::Ticket(_) => {
                return Err(config_error(
                    "system GSSAPI requires a keytab or ticket cache",
                ))
            }
        };
        let cache =
            CString::new(cache).map_err(|_| config_error("invalid Kerberos ticket cache"))?;
        let keytab = keytab
            .map(|s| CString::new(s.as_str()))
            .transpose()
            .map_err(|_| config_error("invalid Kerberos keytab"))?;
        let mut entries = vec![KeyValue {
            key: c"ccache".as_ptr(),
            value: cache.as_ptr(),
        }];
        if let Some(path) = &keytab {
            entries.push(KeyValue {
                key: c"client_keytab".as_ptr(),
                value: path.as_ptr(),
            });
        }
        let store = Store {
            count: entries.len() as u32,
            elements: entries.as_ptr(),
        };
        let mechanism = Oid::new(KRB5);
        let mechs = OidSet {
            count: 1,
            elements: &mechanism,
        };
        // SAFETY: the descriptors and backing C strings remain live until
        // acquisition returns. Only initiator credentials are requested.
        let major = unsafe {
            (api.gss_acquire_cred_from)(
                &mut minor,
                ctx.client,
                0,
                &mechs,
                1,
                &store,
                &mut ctx.cred,
                null_mut(),
                null_mut(),
            )
        };
        check(major, minor)?;
        Ok(Box::new(ctx))
    }
}

impl GssapiContext for Context {
    fn step(&mut self, input: &[u8]) -> Result<GssapiStep> {
        let mut minor = 0;
        let mut output = Buffer::default();
        let input = Buffer::input(input);
        // SAFETY: the context owns all handles. The borrowed input and writable
        // outputs remain live for the call. No channel bindings are supplied.
        let major = unsafe {
            (self.api.gss_init_sec_context)(
                &mut minor,
                self.cred,
                &mut self.context,
                self.server,
                &Oid::new(KRB5),
                REQUIRED | CONF,
                0,
                null_mut(),
                &input,
                null_mut(),
                &mut output,
                &mut self.flags,
                null_mut(),
            )
        };
        // SAFETY: output was initialized by gss_init_sec_context.
        let token = unsafe { output.take(self.api) };
        if major != 1 {
            check(major, minor)?;
        } // GSS_S_CONTINUE_NEEDED
        if major == 0 && self.flags & REQUIRED != REQUIRED {
            return Err(auth_error("insufficient Kerberos context protection"));
        }
        Ok(GssapiStep {
            token,
            complete: major == 0,
        })
    }

    fn confidentiality_available(&self) -> bool {
        self.flags & CONF != 0
    }

    fn wrap_size_limit(&mut self, confidential: bool, max_token: usize) -> Result<usize> {
        let (mut minor, mut limit) = (0, 0);
        // SAFETY: live context and writable scalar outputs.
        let major = unsafe {
            (self.api.gss_wrap_size_limit)(
                &mut minor,
                self.context,
                confidential.into(),
                0,
                max_token as u32,
                &mut limit,
            )
        };
        check(major, minor)?;
        Ok(limit as usize)
    }

    fn wrap(&mut self, data: &[u8], confidential: bool) -> Result<Vec<u8>> {
        self.protect(data, confidential, true)
    }

    fn unwrap(&mut self, token: &[u8], confidential: bool) -> Result<Vec<u8>> {
        self.protect(token, confidential, false)
    }
}

impl Context {
    fn protect(&mut self, data: &[u8], confidential: bool, send: bool) -> Result<Vec<u8>> {
        let (mut minor, mut encrypted) = (0, 0);
        let input = Buffer::input(data);
        let mut output = Buffer::default();
        // SAFETY: the context is exclusively owned and all buffer descriptors
        // and input bytes are valid for the duration of the call.
        let major = unsafe {
            if send {
                (self.api.gss_wrap)(
                    &mut minor,
                    self.context,
                    confidential.into(),
                    0,
                    &input,
                    &mut encrypted,
                    &mut output,
                )
            } else {
                (self.api.gss_unwrap)(
                    &mut minor,
                    self.context,
                    &input,
                    &mut output,
                    &mut encrypted,
                    null_mut(),
                )
            }
        };
        // SAFETY: output was initialized by the selected GSS operation.
        let bytes = unsafe { output.take(self.api) };
        check(major, minor)?;
        if (encrypted != 0) != confidential {
            return Err(auth_error("unexpected GSSAPI confidentiality flag"));
        }
        Ok(bytes)
    }
}
