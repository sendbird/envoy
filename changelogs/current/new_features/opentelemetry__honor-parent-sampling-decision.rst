Added :ref:`honor_parent_sampling_decision
<envoy_v3_api_field_config.trace.v3.OpenTelemetryConfig.honor_parent_sampling_decision>` to the
OpenTelemetry tracer. When it is set to ``true``, a span that continues a valid parent span context
keeps the parent's sampling decision, or the configured sampler's decision, if the request was only
not selected by :ref:`random_sampling
<envoy_v3_api_field_extensions.filters.network.http_connection_manager.v3.HttpConnectionManager.Tracing.random_sampling>`.
Rejections by ``overall_sampling`` or ``client_sampling``, missing or invalid request IDs and health
checks still prevent sampling. The default behavior is unchanged.
