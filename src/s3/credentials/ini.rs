//! Lightweight AWS INI parser for `~/.aws/config` and `~/.aws/credentials`.
//!
//! Supports `[default]`, `[profile NAME]`, `[NAME]`, `[sso-session NAME]`,
//! comment lines (`#` / `;`), and safely ignores nested indented sub-properties
//! (such as `s3 = \n  max_concurrent_requests = 10`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Parsed key-value map for a single AWS profile or `[sso-session]` section.
pub type ProfileMap = HashMap<String, String>;

/// Merged view of `~/.aws/config` and `~/.aws/credentials`.
#[derive(Debug, Default, Clone)]
pub struct AwsIniFiles {
    /// Profiles keyed by normalized profile name (e.g. `"default"`, `"prod"`).
    pub profiles: HashMap<String, ProfileMap>,
    /// `[sso-session NAME]` blocks from `~/.aws/config`.
    pub sso_sessions: HashMap<String, ProfileMap>,
}

impl AwsIniFiles {
    /// Load `~/.aws/config` and `~/.aws/credentials` using standard AWS env vars
    /// (`AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, `HOME`).
    pub fn load_default() -> Self {
        let config_path = default_config_path();
        let creds_path = default_credentials_path();
        Self::load_from_paths(config_path.as_deref(), creds_path.as_deref())
    }

    /// Load from explicit optional config and credentials file paths.
    pub fn load_from_paths(config_path: Option<&Path>, creds_path: Option<&Path>) -> Self {
        let mut out = Self::default();
        if let Some(path) = config_path
            && let Ok(text) = std::fs::read_to_string(path)
        {
            out.parse_into(&text, true);
        }
        if let Some(path) = creds_path
            && let Ok(text) = std::fs::read_to_string(path)
        {
            out.parse_into(&text, false);
        }
        out
    }

    fn parse_into(&mut self, text: &str, is_config: bool) {
        enum Section {
            None,
            Profile(String),
            SsoSession(String),
        }

        let mut current = Section::None;
        let mut in_nested_block = false;

        for raw_line in text.lines() {
            // Strip optional UTF-8 BOM on the very first line.
            let line = raw_line.strip_prefix('\u{FEFF}').unwrap_or(raw_line);
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
                continue;
            }

            // Section header `[...]`
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                in_nested_block = false;
                let header = trimmed[1..trimmed.len() - 1].trim();
                if is_config {
                    if let Some(rest) = strip_keyword_prefix(header, "profile") {
                        let name = rest.trim();
                        current = if name.is_empty() {
                            Section::None
                        } else {
                            Section::Profile(name.to_string())
                        };
                    } else if let Some(rest) = strip_keyword_prefix(header, "sso-session") {
                        let name = rest.trim();
                        current = if name.is_empty() {
                            Section::None
                        } else {
                            Section::SsoSession(name.to_string())
                        };
                    } else if header == "default" {
                        current = Section::Profile("default".to_string());
                    } else {
                        // Ignore `[services ...]`, `[preview]`, etc.
                        current = Section::None;
                    }
                } else {
                    current = if header.is_empty() {
                        Section::None
                    } else {
                        Section::Profile(header.to_string())
                    };
                }
                continue;
            }

            // Indented sub-property lines belong to a parent nested property
            // (e.g. `s3 = \n  addressing_style = path`) and must not overwrite
            // top-level keys of the profile.
            if line.starts_with(' ') || line.starts_with('\t') {
                if in_nested_block {
                    continue;
                }
                // Indented line outside a nested block: ignore safely.
                continue;
            }

            let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
                continue;
            };
            let key = raw_key.trim().to_ascii_lowercase();
            let val = raw_val.trim();
            if key.is_empty() {
                continue;
            }
            if val.is_empty() {
                // `s3 =` starts a nested sub-property block.
                in_nested_block = true;
                continue;
            }
            in_nested_block = false;

            match &current {
                Section::None => {}
                Section::Profile(name) => {
                    self.profiles
                        .entry(name.clone())
                        .or_default()
                        .insert(key, val.to_string());
                }
                Section::SsoSession(name) => {
                    self.sso_sessions
                        .entry(name.clone())
                        .or_default()
                        .insert(key, val.to_string());
                }
            }
        }
    }

    /// Look up a profile by name.
    pub fn profile(&self, name: &str) -> Option<&ProfileMap> {
        self.profiles.get(name)
    }

    /// Look up an `[sso-session NAME]` section by name.
    pub fn sso_session(&self, name: &str) -> Option<&ProfileMap> {
        self.sso_sessions.get(name)
    }
}

fn strip_keyword_prefix<'a>(header: &'a str, keyword: &str) -> Option<&'a str> {
    let rest = header.strip_prefix(keyword)?;
    if rest.starts_with(' ') || rest.starts_with('\t') {
        Some(rest)
    } else {
        None
    }
}

/// Active AWS profile name (`AWS_PROFILE` -> `AWS_DEFAULT_PROFILE` -> `"default"`).
pub fn active_profile_name() -> String {
    for var in ["AWS_PROFILE", "AWS_DEFAULT_PROFILE"] {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    "default".to_string()
}

pub fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
}

pub fn default_config_path() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("AWS_CONFIG_FILE") {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    home_dir().map(|h| h.join(".aws").join("config"))
}

pub fn default_credentials_path() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("AWS_SHARED_CREDENTIALS_FILE") {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    home_dir().map(|h| h.join(".aws").join("credentials"))
}

/// Resolve the active profile's `region` purely from local INI files.
pub fn resolve_profile_region() -> Option<String> {
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    files
        .profile(&profile_name)
        .and_then(|p| p.get("region"))
        .map(|r| r.trim().to_string())
        .filter(|r| !r.is_empty())
}

/// Resolve the active profile's `ca_bundle` path from local INI files.
pub fn resolve_profile_ca_bundle() -> Option<String> {
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    files
        .profile(&profile_name)
        .and_then(|p| p.get("ca_bundle"))
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
}
