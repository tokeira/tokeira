//! Admission of names and identifiers that reach DSQL text columns, including
//! through derived dispatch and visibility rows. Keep this at ingress so older
//! history and opaque payload bytes remain readable.

/// DSQL rejects U+0000 even with UTF8 on both ends. Name the field as in
/// service/frontend/errors.go:26-32 @ v1.32.0 and never echo the offending
/// value into a failure that might itself be persisted.
pub(crate) fn check_text(field: &str, value: &str) -> Result<(), String> {
    if value.contains('\0') {
        return Err(format!(
            "{field} must not contain the NUL character (U+0000)."
        ));
    }
    Ok(())
}

pub(crate) fn check_version(deployment: &str, build: &str) -> Result<(), String> {
    check_text("DeploymentName", deployment)?;
    check_text("BuildId", build)
}
