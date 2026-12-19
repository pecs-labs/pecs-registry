//! Shared namespace helpers for resources owned by a registry group.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceNamespace {
    namespace: String,
    group: String,
}

impl ResourceNamespace {
    pub fn new(namespace: &str, group: &str) -> Self {
        Self {
            namespace: encode_segment(namespace),
            group: encode_segment(group),
        }
    }

    pub fn scope(&self) -> String {
        format!("{}:{}", self.namespace, self.group)
    }

    pub fn key(&self, resource: &str) -> String {
        format!("{}:{}", self.scope(), resource.trim_start_matches(':'))
    }

    pub fn cache_prefix(&self, prefix: &str) -> String {
        format!("{}:{}", self.key("cache"), prefix)
    }

    /// Replaces a stale group segment in conventional /namespace/group/... lock prefixes.
    pub fn lock_prefix(&self, prefix: &str) -> String {
        let prefix = prefix.trim_matches('/');
        let mut parts = prefix.splitn(3, '/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(ns), Some(_old_group), Some(rest)) if ns == self.namespace => {
                format!("/{}/{}/{}", self.namespace, self.group, rest)
            }
            _ => format!("/{}/{}/{}", self.namespace, self.group, prefix),
        }
    }
}

fn encode_segment(value: &str) -> String {
    let value = value.trim_matches('/');
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    if encoded.is_empty() || encoded == "." || encoded == ".." {
        "_".into()
    } else {
        encoded
    }
}

#[cfg(test)]
mod tests {
    use super::ResourceNamespace;

    #[test]
    fn resource_keys_and_locks_share_registry_group_scope() {
        let dev = ResourceNamespace::new("pecs", "local/dev");
        let prod = ResourceNamespace::new("pecs", "prod");
        assert_eq!(dev.key("video:stream"), "pecs:local%2Fdev:video:stream");
        assert_ne!(dev.key("video:stream"), prod.key("video:stream"));
        assert_eq!(dev.cache_prefix("cache_"), "pecs:local%2Fdev:cache:cache_");
        assert_eq!(prod.lock_prefix("/pecs/test/locks"), "/pecs/prod/locks");
        assert_eq!(prod.lock_prefix("/custom/locks"), "/pecs/prod/custom/locks");
    }
}
