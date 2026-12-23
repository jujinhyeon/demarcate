// Compiles small crates and checks where the compiler reports an error in a transactional function.

use std::path::Path;
use std::process::Command;

const PRELUDE: &str = "#![deny(warnings)]
use demarcate::transactional;
pub struct Service { pub value: i64 }
";

/// Returns the first line of every error, with the source text that starts at its position.
fn errors(name: &str, source: &str) -> Vec<(String, String)> {
    let workspace = Path::new(env!("CARGO_TARGET_TMPDIR")).join("diagnostics");
    let directory = workspace.join(name);
    let demarcate = env!("CARGO_MANIFEST_DIR");
    let source = format!("{PRELUDE}{source}");
    std::fs::create_dir_all(directory.join("src")).unwrap();
    std::fs::copy(Path::new(demarcate).join("../../Cargo.lock"), directory.join("Cargo.lock")).unwrap();
    std::fs::write(directory.join("src/lib.rs"), &source).unwrap();
    std::fs::write(
        directory.join("Cargo.toml"),
        format!(
            "[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\n\
             [dependencies]\ndemarcate = {{ path = {demarcate:?} }}\n\n[workspace]\n"
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO"))
        .args(["check", "--offline", "--quiet", "--message-format=short", "--color=never"])
        .current_dir(&directory)
        .env("CARGO_TARGET_DIR", workspace.join("target"))
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();

    let errors: Vec<_> = stderr
        .lines()
        .filter_map(|line| {
            let mut parts = line.strip_prefix("src/lib.rs:")?.splitn(3, ':');
            let row: usize = parts.next()?.parse().ok()?;
            let column: usize = parts.next()?.parse().ok()?;
            let message = parts.next()?.trim().to_owned();
            let text = source.lines().nth(row - 1)?.chars().skip(column - 1).collect();
            message.starts_with("error").then_some((message, text))
        })
        .collect();
    assert_eq!(output.status.success(), errors.is_empty(), "{stderr}");
    errors
}

#[test]
fn a_mismatch_in_the_returned_value_is_reported_at_the_value() {
    let errors = errors(
        "demarcate-diagnostics-value",
        "#[transactional]
pub async fn count() -> Result<i64, demarcate::TransactionError> {
    Ok(\"text\")
}

impl Service {
    #[transactional]
    pub async fn early(&self) -> Result<i64, demarcate::TransactionError> {
        if self.value > 1 {
            return Ok(true);
        }
        Ok(self.value)
    }
}
",
    );
    let positions: Vec<_> = errors.iter().map(|(_, text)| text.as_str()).collect();
    assert_eq!(positions, ["\"text\")", "true);"], "{errors:?}");
    assert!(errors.iter().all(|(message, _)| message.contains("E0308")), "{errors:?}");
}

#[test]
fn a_function_without_a_result_gives_one_error_at_its_name() {
    let errors = errors(
        "demarcate-diagnostics-unit",
        "#[transactional]
impl Service {
    pub async fn log(&self) {
        let _ = self.value;
    }
}
",
    );
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].0.contains("needs this function to return `Result<T, E>`"), "{errors:?}");
    assert!(errors[0].1.starts_with("log("), "{errors:?}");
}

#[test]
fn a_transactional_function_compiles_where_a_lint_is_forbidden() {
    let errors = errors(
        "demarcate-diagnostics-forbid",
        "#[forbid(unreachable_code)]
impl Service {
    #[transactional]
    pub async fn count(&self) -> Result<i64, demarcate::TransactionError> {
        Ok(self.value)
    }
}
",
    );
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn functions_of_every_shape_compile_without_a_warning() {
    let errors = errors(
        "demarcate-diagnostics-valid",
        "pub trait Shape { fn area(&self) -> i64; }

#[transactional]
impl Service {
    pub async fn borrowed(&self) -> Result<&i64, demarcate::TransactionError> {
        Ok(&self.value)
    }
    pub async fn own(self) -> Result<Self, demarcate::TransactionError> {
        Ok(self)
    }
    pub async fn named<'a>(&self, text: &'a str) -> Result<&'a str, demarcate::TransactionError> {
        if text.is_empty() {
            return Ok(\"\");
        }
        Ok(text)
    }
    pub async fn boxed(&self, shape: Box<dyn Shape + Send>) -> Result<Box<dyn Shape + Send>, demarcate::TransactionError> {
        Ok(shape)
    }
    pub async fn generic<T: Send, const N: usize>(&self, values: [T; N]) -> Result<[T; N], demarcate::TransactionError> {
        Ok(values)
    }
    pub async fn opaque(&self) -> Result<impl Iterator<Item = i64>, demarcate::TransactionError> {
        Ok(std::iter::once(self.value))
    }
    pub async fn unreachable(&self) -> Result<std::convert::Infallible, demarcate::TransactionError> {
        Err(demarcate::TransactionError::Usage(\"never\".into()))
    }
}

pub fn is_send(service: &Service) -> impl Future<Output = Result<&i64, demarcate::TransactionError>> + Send {
    service.borrowed()
}
",
    );
    assert!(errors.is_empty(), "{errors:?}");
}
