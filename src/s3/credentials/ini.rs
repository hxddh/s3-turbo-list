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
    /// `[services NAME]` blocks from `~/.aws/config`, keyed by services section
    /// name -> service identifier (e.g. `"s3"`) -> key-value map.
    pub services: HashMap<String, HashMap<String, ProfileMap>>,
    /// Nested sub-property blocks inside `[profile NAME]` (e.g. `s3 =\n addressing_style = path`),
    /// keyed by profile name -> block name (e.g. `"s3"`) -> key-value map.
    pub profile_nested: HashMap<String, HashMap<String, ProfileMap>>,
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
            Services(String),
        }

        let mut current = Section::None;
        let mut in_nested_block = false;
        let mut current_service_id: Option<String> = None;

        for raw_line in text.lines() {
            // Strip optional UTF-8 BOM on the very first line.
            let line = raw_line.strip_prefix('\u{FEFF}').unwrap_or(raw_line);
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
                continue;
            }

            // Section header `[...]` (with optional trailing `#` / `;` inline comment).
            // Any line starting with `[` starts a new section boundary: if malformed,
            // reset `current = Section::None` so subsequent keys NEVER bleed into the
            // previous profile.
            if let Some(after_open) = trimmed.strip_prefix('[') {
                in_nested_block = false;
                current_service_id = None;
                let Some((raw_header, trailing)) = after_open.split_once(']') else {
                    current = Section::None;
                    continue;
                };
                let trailing = trailing.trim();
                if !trailing.is_empty() && !trailing.starts_with('#') && !trailing.starts_with(';')
                {
                    current = Section::None;
                    continue;
                }
                let header = raw_header.trim();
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
                    } else if let Some(rest) = strip_keyword_prefix(header, "services") {
                        let name = rest.trim();
                        current = if name.is_empty() {
                            Section::None
                        } else {
                            Section::Services(name.to_string())
                        };
                    } else if header == "default" {
                        current = Section::Profile("default".to_string());
                    } else {
                        // Ignore `[preview]`, etc.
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
            // (e.g. `s3 = \n  endpoint_url = ...` inside `[services NAME]`,
            // or `s3 = \n  addressing_style = path` inside `[profile NAME]`).
            if line.starts_with(' ') || line.starts_with('\t') {
                if in_nested_block
                    && let Some(ref svc_id) = current_service_id
                    && let Some((raw_key, raw_val)) = trimmed.split_once('=')
                {
                    let key = raw_key.trim().to_ascii_lowercase();
                    let val = raw_val.trim();
                    if !key.is_empty() {
                        match &current {
                            Section::Services(svc_section) => {
                                self.services
                                    .entry(svc_section.clone())
                                    .or_default()
                                    .entry(svc_id.clone())
                                    .or_default()
                                    .insert(key, val.to_string());
                            }
                            Section::Profile(prof_name) => {
                                self.profile_nested
                                    .entry(prof_name.clone())
                                    .or_default()
                                    .entry(svc_id.clone())
                                    .or_default()
                                    .insert(key, val.to_string());
                            }
                            Section::None | Section::SsoSession(_) => {}
                        }
                    }
                }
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
                current_service_id = Some(key);
                continue;
            }
            in_nested_block = false;
            current_service_id = None;

            match &current {
                Section::None | Section::Services(_) => {}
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

    /// Look up `[profile NAME]` nested `s3 = \n addressing_style = ...`.
    pub fn profile_s3_addressing_style(&self, profile_name: &str) -> Option<String> {
        self.profile_nested
            .get(profile_name)
            .and_then(|m| m.get("s3"))
            .and_then(|s3| s3.get("addressing_style"))
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty())
    }

    /// Look up an S3-specific (or profile-global) `endpoint_url` for `profile_name`
    /// following AWS SDK precedence: `[services NAME]` `s3.endpoint_url` -> profile `endpoint_url`.
    pub fn profile_s3_endpoint_url(&self, profile_name: &str) -> Option<String> {
        let profile = self.profile(profile_name)?;
        if let Some(svc_section) = profile
            .get("services")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            && let Some(ep) = self
                .services
                .get(svc_section)
                .and_then(|svcs| svcs.get("s3"))
                .and_then(|s3| s3.get("endpoint_url"))
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
        {
            return Some(ep.to_string());
        }
        profile
            .get("endpoint_url")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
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

/// Explicitly requested AWS profile name from `AWS_PROFILE` / `AWS_DEFAULT_PROFILE`,
/// or `None` when using the implicit `"default"` profile.
pub fn explicit_profile_name() -> Option<String> {
    for var in ["AWS_PROFILE", "AWS_DEFAULT_PROFILE"] {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// Active AWS profile name (`AWS_PROFILE` -> `AWS_DEFAULT_PROFILE` -> `"default"`).
pub fn active_profile_name() -> String {
    explicit_profile_name().unwrap_or_else(|| "default".to_string())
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

/// Resolve the active profile's S3 `endpoint_url` (`[services]` `s3.endpoint_url`,
/// else profile-level `endpoint_url`) from local INI files.
pub fn resolve_profile_endpoint_url() -> Option<String> {
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    files.profile_s3_endpoint_url(&profile_name)
}

/// Resolve whether FIPS AWS endpoints are enabled (`AWS_USE_FIPS_ENDPOINT` env var ->
/// active profile `use_fips_endpoint` -> `false`). Rejects invalid boolean values
/// explicitly instead of silently ignoring FIPS configuration.
pub fn resolve_use_fips_endpoint() -> Result<bool, String> {
    if let Ok(raw) = std::env::var("AWS_USE_FIPS_ENDPOINT") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return parse_aws_bool(trimmed, "AWS_USE_FIPS_ENDPOINT");
        }
    }
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    if let Some(raw) = files
        .profile(&profile_name)
        .and_then(|p| p.get("use_fips_endpoint"))
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
    {
        return parse_aws_bool(raw, "profile use_fips_endpoint");
    }
    Ok(false)
}

/// Resolve the active profile's nested `s3.addressing_style` (`"path"`, `"virtual"`, `"auto"`).
pub fn resolve_profile_s3_addressing_style() -> Option<String> {
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    files.profile_s3_addressing_style(&profile_name)
}

/// Resolve whether dualstack (IPv4 + IPv6) AWS endpoints are enabled
/// (`AWS_USE_DUALSTACK_ENDPOINT` env var -> active profile `use_dualstack_endpoint` -> `false`).
pub fn resolve_use_dualstack_endpoint() -> Result<bool, String> {
    if let Ok(raw) = std::env::var("AWS_USE_DUALSTACK_ENDPOINT") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return parse_aws_bool(trimmed, "AWS_USE_DUALSTACK_ENDPOINT");
        }
    }
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    if let Some(raw) = files
        .profile(&profile_name)
        .and_then(|p| p.get("use_dualstack_endpoint"))
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
    {
        return parse_aws_bool(raw, "profile use_dualstack_endpoint");
    }
    Ok(false)
}

/// Resolve whether configured endpoint URLs from environment variables and
/// `~/.aws/config` should be ignored (`AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` ->
/// active profile `ignore_configured_endpoint_urls` -> `false`). Explicit CLI
/// flags (`--endpoint-url` / `--target-endpoint-url`) are still honored.
pub fn resolve_ignore_configured_endpoint_urls() -> Result<bool, String> {
    if let Ok(raw) = std::env::var("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return parse_aws_bool(trimmed, "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS");
        }
    }
    let files = AwsIniFiles::load_default();
    let profile_name = active_profile_name();
    if let Some(raw) = files
        .profile(&profile_name)
        .and_then(|p| p.get("ignore_configured_endpoint_urls"))
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
    {
        return parse_aws_bool(raw, "profile ignore_configured_endpoint_urls");
    }
    Ok(false)
}

fn parse_aws_bool(raw: &str, source: &str) -> Result<bool, String> {
    if raw.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if raw.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(format!(
            "invalid boolean value '{raw}' for {source} (expected 'true' or 'false')"
        ))
    }
}
