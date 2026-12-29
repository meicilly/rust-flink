//! Compile a real user program in the caller's temporary directory.
use rh_common_error::Result;
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

/// A collection source and a print sink, with arguments visible in the job name.
pub const NATIVE: &str = r#"
package example;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Job {
    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("wait")) Thread.sleep(60000);
        System.out.println("user output");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData("one", "二").print("native");
        env.execute("native " + String.join("|", args));
        if (args.length > 0 && args[0].equals("fail")) throw new IllegalStateException("failure after execute");
    }
}
"#;

/// A keyed map with a captured offset followed by a non-keyed filter.
pub const CUSTOM: &str = r#"
package example;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Job {
    public static final class Add implements MapFunction<Integer, Integer> {
        private final int offset;
        Add(int offset) { this.offset = offset; }
        public Integer map(Integer value) { return value + offset; }
    }
    public static final class Keep implements FilterFunction<Integer> {
        public boolean filter(Integer value) { return value > 9; }
    }
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData(1, 2, 3).keyBy(n -> n)
            .map(new Add(Integer.parseInt(args[0]))).name("add offset").setMaxParallelism(64)
            .filter(new Keep()).name("keep large").print();
        env.execute("custom " + String.join("|", args));
    }
}
"#;

fn run(command: &mut Command) -> Result<()> {
    let output = command.output()?;
    assert!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// Build example.Job with an optional Main-Class entry and no bundled Flink dependencies.
pub fn compile(dir: &Path, source: &str, main_class: bool) -> Result<PathBuf> {
    let tools = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools");
    let bin = tools.join("jdk/bin");
    let classes = dir.join("classes");
    let java = dir.join("Job.java");
    let jar = dir.join("user program.jar");
    fs::create_dir(&classes)?;
    fs::write(&java, source)?;
    run(Command::new(bin.join("javac"))
        .args(["-encoding", "UTF-8", "-cp"])
        .arg(tools.join("flink-2.0.0/lib/*"))
        .arg("-d")
        .arg(&classes)
        .arg(java))?;
    let mut pack = Command::new(bin.join("jar"));
    pack.args(["--create", "--file"]).arg(&jar);
    if main_class {
        pack.args(["--main-class", "example.Job"]);
    }
    run(pack.arg("-C").arg(classes).arg("."))?;
    Ok(jar)
}
