use flink_cluster::{bootstrap, ProcessRole};

fn main() -> rh_common_error::Result<()> {
    bootstrap(ProcessRole::TaskManager)
}
