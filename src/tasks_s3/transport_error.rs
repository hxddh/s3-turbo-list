//! S3 error classification and compat-trace events for a segment's requests.

use super::S3TaskContext;
use crate::error::*;
use crate::s3::S3Error;
use crate::trace::S3CompatEvent;
use log::debug;

/// One ListObjectsV2 / ListObjectVersions request of a segment's chain, as the
/// compat trace records it.
#[derive(Clone, Copy)]
pub(super) struct TracedRequest<'a> {
    pub(super) prefix: &'a str,
    pub(super) start_after: &'a str,
    /// The continuation token this request sent (none on a chain's first page).
    pub(super) continuation_token: Option<&'a str>,
    pub(super) retry_attempt: u32,
    pub(super) latency_ms: u64,
    /// The page was sent a second time, being slow (`hedge`).
    pub(super) hedged: bool,
}

impl TracedRequest<'_> {
    /// This request's trace event with the run-level fields filled in, or
    /// `None` when tracing is off, so nothing is built for nothing.
    pub(super) fn event(&self, ctx: &S3TaskContext, http_status: u16) -> Option<S3CompatEvent> {
        ctx.trace_writer.as_ref()?;
        let mut event = S3CompatEvent::new(
            if ctx.versions {
                "ListObjectVersions"
            } else {
                "ListObjectsV2"
            },
            &ctx.endpoint_url,
            &ctx.s3_bucket_name,
            self.prefix,
        );
        event.region = ctx.region.clone();
        event.addressing_style = ctx.addressing_style.clone();
        event.start_after = (!self.start_after.is_empty()).then(|| self.start_after.to_string());
        event.continuation_token = self.continuation_token.map(str::to_string);
        event.delimiter = ctx.delimiter.clone();
        event.max_keys = ctx.max_keys;
        event.retry_attempt = self.retry_attempt;
        event.latency_ms = self.latency_ms;
        event.http_status = http_status;
        event.next_continuation_token_present = Some(false);
        event.hedged = self.hedged.then_some(true);
        Some(event)
    }

    /// The trace event of a failed request.
    pub(super) fn failure(
        &self,
        ctx: &S3TaskContext,
        http_status: u16,
        code: Option<String>,
        message: Option<String>,
        retryable: bool,
    ) -> Option<S3CompatEvent> {
        let mut event = self.event(ctx, http_status)?;
        event.s3_error_code = code;
        event.s3_error_message = message;
        event.retryable = retryable;
        event.fatal = !retryable;
        Some(event)
    }
}

pub(super) fn write_trace(ctx: &S3TaskContext, event: Option<S3CompatEvent>) {
    if let (Some(writer), Some(event)) = (&ctx.trace_writer, event) {
        writer.write_event(event);
    }
}

pub(super) fn handle_s3_error(
    err: S3Error,
    next_start: &str,
    ctx: &S3TaskContext,
    traced: TracedRequest<'_>,
) -> Result<(), FlatRuntimeError> {
    let tracker = ctx.get_tracker();
    let kind = err.classify(ctx.window.has_answered());
    let retryable = kind.is_retryable();

    if let S3Error::Service {
        status,
        code,
        message,
        request_id,
        bucket_region,
        body_excerpt,
        ..
    } = err
    {
        ctx.window.mark_answered();
        if kind.is_throttle() || is_throttle_response(code.as_deref(), Some(status)) {
            ctx.g_state.inc_throttled();
        }
        let detected_region = bucket_region
            .as_deref()
            .map(str::trim)
            .filter(|r| !r.is_empty() && crate::s3::endpoint::validate_region(r).is_ok());
        let mut msg = message.unwrap_or_else(|| "Unknown S3 error".into());
        if matches!(
            kind,
            ErrorKind::PermanentRedirect | ErrorKind::AuthHeaderMalformed
        ) && let Some(region) = detected_region
            && !msg.contains(region)
        {
            msg = format!("{msg} (bucket region: {region}; retry with --region {region})");
        }
        write_trace(
            ctx,
            traced
                .failure(ctx, status, code.clone(), Some(msg.clone()), retryable)
                .map(|mut event| {
                    event.request_id = request_id.clone();
                    event.truncated_raw_body = body_excerpt.clone();
                    event
                }),
        );
        debug!(
            "Service error: code={:?}, msg={:?}, http={}",
            code, msg, status
        );
        return Err(
            FlatRuntimeError::new(kind, msg, next_start.into()).with_s3_error_details(
                status,
                code,
                request_id,
                body_excerpt,
                tracker,
            ),
        );
    }

    if matches!(kind, ErrorKind::ClientConnectionTimeout) {
        ctx.g_state.inc_s3_client_timeout();
    } else if matches!(
        kind,
        ErrorKind::ClientGeneric | ErrorKind::CredentialsTransient
    ) {
        ctx.g_state.inc_s3_client_generic_error();
    }

    let (trace_code, msg) = match err {
        S3Error::MissingCredentials(_) => (
            "MissingCredentials",
            MISSING_CREDENTIALS_MESSAGE.to_string(),
        ),
        S3Error::Timeout(cause) => (
            "ConnectionTimeout",
            format!("connection timed out: {cause}"),
        ),
        S3Error::DnsNotFound(cause) | S3Error::Connect(cause) => {
            if kind == ErrorKind::EndpointUnreachable {
                (
                    "EndpointUnreachable",
                    format!(
                        "cannot connect to {}: {}",
                        crate::redact::redact_url(&ctx.endpoint_url),
                        cause
                    ),
                )
            } else {
                ("ConnectFailure", cause)
            }
        }
        S3Error::ProxyConfig(msg) => ("ProxyConfigError", msg),
        S3Error::TlsHostnameMismatch(msg) | S3Error::Tls(msg) => ("TlsError", msg),
        S3Error::InvalidRequest(msg) => ("InvalidRequest", msg),
        S3Error::UnsupportedResponse(msg) => ("UnsupportedResponse", msg),
        S3Error::MalformedResponse(msg) => ("MalformedResponse", msg),
        S3Error::Credentials(msg) => ("CredentialsProviderError", msg),
        S3Error::CredentialsTransient(msg) => ("CredentialsRefreshTransient", msg),
        S3Error::Transport(msg) | S3Error::XmlParse(msg) => ("TransportFailure", msg),
        S3Error::Service { .. } => unreachable!("handled above"),
    };
    debug!("{trace_code}: {msg}");
    write_trace(
        ctx,
        traced.failure(
            ctx,
            0,
            Some(trace_code.into()),
            Some(msg.clone()),
            retryable,
        ),
    );
    Err(FlatRuntimeError::new(kind, msg, next_start.into()))
}
