//! S3 error classification and compat-trace events for a segment's requests.

use crate::core::S3TaskContext;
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

pub(super) fn handle_sdk_error(
    err: S3Error,
    next_start: &str,
    ctx: &S3TaskContext,
    traced: TracedRequest<'_>,
) -> Result<(), FlatRuntimeError> {
    let tracker = ctx.get_tracker();

    match err {
        S3Error::Service {
            status,
            code,
            message,
            request_id,
            body_excerpt,
            ..
        } => {
            ctx.g_state.mark_answered();
            ctx.window.mark_answered();
            let kind = ErrorKind::from_service_response(code.as_deref(), status);
            let retryable = kind.is_retryable();

            if kind.is_throttle() || is_throttle_response(code.as_deref(), Some(status)) {
                ctx.g_state.inc_throttled();
            }

            write_trace(
                ctx,
                traced
                    .failure(ctx, status, code.clone(), message.clone(), retryable)
                    .map(|mut event| {
                        event.request_id = request_id.clone();
                        event.truncated_raw_body = body_excerpt.clone();
                        event
                    }),
            );

            debug!(
                "Service error: code={:?}, msg={:?}, http={}",
                code, message, status
            );

            Err(FlatRuntimeError::new(
                kind,
                message.unwrap_or_else(|| "Unknown S3 error".into()),
                next_start.into(),
            )
            .with_s3_error_details(status, code, request_id, body_excerpt, tracker))
        }
        S3Error::MissingCredentials(_) => {
            let msg = MISSING_CREDENTIALS_MESSAGE.to_string();
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("MissingCredentials".into()),
                    Some(msg.clone()),
                    false,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::MissingCredentials,
                msg,
                next_start.into(),
            ))
        }
        S3Error::Timeout(cause) => {
            debug!("Transport timeout: {cause}");
            ctx.g_state.inc_s3_client_timeout();
            let msg = format!("connection timed out: {cause}");
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("ConnectionTimeout".into()),
                    Some(msg.clone()),
                    ErrorKind::ClientConnectionTimeout.is_retryable(),
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::ClientConnectionTimeout,
                msg,
                next_start.into(),
            ))
        }
        S3Error::Connect(cause) => {
            debug!("Connect error: {cause}");
            let kind = if !ctx.window.has_answered() {
                ErrorKind::EndpointUnreachable
            } else {
                ctx.g_state.inc_s3_client_generic_error();
                ErrorKind::ClientGeneric
            };
            let retryable = kind.is_retryable();
            let (code, msg) = if kind == ErrorKind::EndpointUnreachable {
                (
                    "EndpointUnreachable",
                    format!(
                        "cannot connect to {}: {}",
                        crate::redact::redact_uri_strict(&ctx.endpoint_url),
                        cause
                    ),
                )
            } else {
                ("ConnectFailure", cause)
            };
            write_trace(
                ctx,
                traced.failure(ctx, 0, Some(code.into()), Some(msg.clone()), retryable),
            );
            Err(FlatRuntimeError::new(kind, msg, next_start.into()))
        }
        S3Error::ProxyConfig(msg) => {
            debug!("Proxy configuration/auth error: {msg}");
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("ProxyConfigError".into()),
                    Some(msg.clone()),
                    false,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::EndpointUnreachable,
                msg,
                next_start.into(),
            ))
        }
        S3Error::Tls(msg) => {
            debug!("TLS configuration/certificate error: {msg}");
            write_trace(
                ctx,
                traced.failure(ctx, 0, Some("TlsError".into()), Some(msg.clone()), false),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::TlsError,
                msg,
                next_start.into(),
            ))
        }
        S3Error::InvalidRequest(msg) => {
            debug!("Invalid HTTP request error: {msg}");
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("InvalidRequest".into()),
                    Some(msg.clone()),
                    false,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::BadRequest,
                msg,
                next_start.into(),
            ))
        }
        S3Error::UnsupportedResponse(msg) => {
            debug!("Unsupported response root element: {msg}");
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("UnsupportedResponse".into()),
                    Some(msg.clone()),
                    false,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::NotImplemented,
                msg,
                next_start.into(),
            ))
        }
        S3Error::Credentials(msg) => {
            debug!("Credential provider error: {msg}");
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("CredentialsProviderError".into()),
                    Some(msg.clone()),
                    false,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::CredentialsProvider,
                msg,
                next_start.into(),
            ))
        }
        S3Error::CredentialsTransient(msg) => {
            debug!("Transient credential refresh error: {msg}");
            ctx.g_state.inc_s3_client_generic_error();
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("CredentialsRefreshTransient".into()),
                    Some(msg.clone()),
                    true,
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::CredentialsTransient,
                msg,
                next_start.into(),
            ))
        }
        S3Error::Transport(msg) | S3Error::XmlParse(msg) => {
            debug!("Transport/XML error: {msg}");
            ctx.g_state.inc_s3_client_generic_error();
            write_trace(
                ctx,
                traced.failure(
                    ctx,
                    0,
                    Some("TransportFailure".into()),
                    Some(msg.clone()),
                    ErrorKind::ClientGeneric.is_retryable(),
                ),
            );
            Err(FlatRuntimeError::new(
                ErrorKind::ClientGeneric,
                msg,
                next_start.into(),
            ))
        }
    }
}
