//! Shared defaults used when constructing service configuration.

/// legacy `defaultString(a, b)`: returns `a` if non-empty, else `b`.
pub fn default_string(a: &str, b: &str) -> String {
    if a.is_empty() {
        b.to_string()
    } else {
        a.to_string()
    }
}
