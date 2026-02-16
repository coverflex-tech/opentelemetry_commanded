defmodule OpentelemetryCommanded.Aggregate do
  @moduledoc false

  require OpenTelemetry.Tracer
  require Logger

  import OpentelemetryCommanded.Util

  alias OpenTelemetry.Span
  alias OpenTelemetry.Ctx

  @tracer_id __MODULE__

  def setup() do
    Logger.debug("[OpentelemetryCommanded.Aggregate] Setting up telemetry handlers")

    result_start =
      :telemetry.attach(
        {__MODULE__, :start},
        [:commanded, :aggregate, :execute, :start],
        &__MODULE__.handle_start/4,
        []
      )

    result_stop =
      :telemetry.attach(
        {__MODULE__, :stop},
        [:commanded, :aggregate, :execute, :stop],
        &__MODULE__.handle_stop/4,
        []
      )

    result_exception =
      :telemetry.attach(
        {__MODULE__, :exception},
        [:commanded, :aggregate, :execute, :exception],
        &__MODULE__.handle_exception/4,
        []
      )

    Logger.debug(
      "[OpentelemetryCommanded.Aggregate] Telemetry attach results: start=#{inspect(result_start)}, stop=#{inspect(result_stop)}, exception=#{inspect(result_exception)}"
    )
  end

  def handle_start(_event, _, meta, _) do
    context = meta.execution_context

    Logger.debug(
      "[OpentelemetryCommanded.Aggregate] handle_start called for command: #{inspect(struct_name(context.command))}, aggregate: #{meta.aggregate_uuid}"
    )

    # The aggregate runs in a GenServer process, separate from the dispatcher.
    # We need to propagate the trace context so the span is properly connected.
    # Try multiple approaches:
    # 1. First try to get context from the caller process (meta.caller)
    # 2. Fall back to trace_ctx from command metadata
    propagate_context(meta.caller, context.metadata["trace_ctx"])

    attributes = [
      "commanded.aggregate_uuid": meta.aggregate_uuid,
      "commanded.aggregate_version": meta.aggregate_version,
      "commanded.application": meta.application,
      "commanded.causation_id": context.causation_id,
      "commanded.command": struct_name(context.command),
      "commanded.correlation_id": context.correlation_id,
      "commanded.function": context.function,
      "messaging.conversation_id": context.correlation_id,
      "messaging.destination": context.handler,
      "messaging.destination_kind": "aggregate",
      "messaging.message_id": context.causation_id,
      "messaging.operation": "receive",
      "messaging.system": "commanded"
    ]

    OpentelemetryTelemetry.start_telemetry_span(
      @tracer_id,
      "commanded.aggregate.execute",
      meta,
      %{
        kind: :consumer,
        attributes: attributes
      }
    )
  end

  def handle_stop(_event, _measurements, meta, _) do
    # ensure the correct span is current
    ctx = OpentelemetryTelemetry.set_current_telemetry_span(@tracer_id, meta)

    events = Map.get(meta, :events, [])
    Span.set_attribute(ctx, :"commanded.event_count", Enum.count(events))

    if error = meta[:error] do
      Span.set_status(ctx, OpenTelemetry.status(:error, inspect(error)))
    end

    OpentelemetryTelemetry.end_telemetry_span(@tracer_id, meta)
  end

  def handle_exception(
        _event,
        _measurements,
        %{kind: kind, reason: reason, stacktrace: stacktrace} = meta,
        _config
      ) do
    ctx = OpentelemetryTelemetry.set_current_telemetry_span(@tracer_id, meta)

    # try to normalize all errors to Elixir exceptions
    exception = Exception.normalize(kind, reason, stacktrace)

    # record exception and mark the span as errored
    Span.record_exception(ctx, exception, stacktrace)
    Span.set_status(ctx, OpenTelemetry.status(:error, inspect(reason)))

    OpentelemetryTelemetry.end_telemetry_span(@tracer_id, meta)
  end

  # Try to propagate context from caller process, fall back to metadata
  defp propagate_context(caller_pid, trace_ctx) when is_pid(caller_pid) do
    try do
      case OpentelemetryProcessPropagator.fetch_ctx(caller_pid) do
        :undefined ->
          safe_context_propagation(trace_ctx)

        parent_ctx ->
          Ctx.attach(parent_ctx)
      end
    rescue
      _ ->
        # If fetch_ctx fails for any reason, fall back to metadata
        safe_context_propagation(trace_ctx)
    catch
      _, _ ->
        safe_context_propagation(trace_ctx)
    end
  end

  defp propagate_context(_caller_pid, trace_ctx) do
    safe_context_propagation(trace_ctx)
  end
end
