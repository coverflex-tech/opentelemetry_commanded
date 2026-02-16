defmodule OpentelemetryCommanded.EventStore do
  @moduledoc false

  require OpenTelemetry.Tracer

  import OpentelemetryCommanded.Util

  alias OpenTelemetry.Span

  @tracer_id __MODULE__

  def setup do
    ~w(
      ack_event
      adapter
      append_to_stream
      delete_snapshot
      delete_subscription
      read_snapshot
      record_snapshot
      stream_forward
      subscribe
      subscribe_to
      unsubscribe
    )a
    |> Enum.each(fn event ->
      :telemetry.attach(
        {__MODULE__, event, :start},
        [:commanded, :event_store, event, :start],
        &__MODULE__.handle_start/4,
        []
      )

      :telemetry.attach(
        {__MODULE__, event, :stop},
        [:commanded, :event_store, event, :stop],
        &__MODULE__.handle_stop/4,
        []
      )

      :telemetry.attach(
        {__MODULE__, event, :exception},
        [:commanded, :event_store, event, :exception],
        &__MODULE__.handle_exception/4,
        []
      )
    end)
  end

  def handle_start([_, _, action, _type], _measurements, meta, _) do
    # Only ack_event has meta.event with trace context
    # Other operations have different metadata structures
    maybe_propagate_context(meta)

    attributes = build_attributes(action, meta)

    OpentelemetryTelemetry.start_telemetry_span(
      @tracer_id,
      "commanded.event_store.#{action}",
      meta,
      %{
        kind: :internal,
        attributes: attributes
      }
    )
  end

  defp maybe_propagate_context(%{event: event}) when is_map(event) do
    case event do
      %{metadata: metadata} when is_map(metadata) ->
        safe_context_propagation(metadata["trace_ctx"])

      _ ->
        nil
    end
  end

  defp maybe_propagate_context(_meta), do: nil

  # ack_event has event with full event data
  defp build_attributes(:ack_event, %{event: event} = meta) do
    base_attributes(meta) ++
      [
        "commanded.causation_id": Map.get(event, :causation_id),
        "commanded.correlation_id": Map.get(event, :correlation_id),
        "commanded.event": Map.get(event, :event_type),
        "commanded.event_id": Map.get(event, :event_id),
        "commanded.event_number": Map.get(event, :event_number),
        "commanded.stream_id": Map.get(event, :stream_id),
        "commanded.stream_version": Map.get(event, :stream_version)
      ]
  end

  # append_to_stream has stream_uuid and expected_version
  defp build_attributes(:append_to_stream, meta) do
    base_attributes(meta) ++
      [
        "commanded.stream_uuid": Map.get(meta, :stream_uuid),
        "commanded.expected_version": Map.get(meta, :expected_version)
      ]
  end

  # stream_forward has stream_uuid, start_version, read_batch_size
  defp build_attributes(:stream_forward, meta) do
    base_attributes(meta) ++
      [
        "commanded.stream_uuid": Map.get(meta, :stream_uuid),
        "commanded.start_version": Map.get(meta, :start_version),
        "commanded.read_batch_size": Map.get(meta, :read_batch_size)
      ]
  end

  # subscribe has stream_uuid
  defp build_attributes(:subscribe, meta) do
    base_attributes(meta) ++
      [
        "commanded.stream_uuid": Map.get(meta, :stream_uuid)
      ]
  end

  # subscribe_to has stream_uuid, subscription_name, start_from
  defp build_attributes(:subscribe_to, meta) do
    base_attributes(meta) ++
      [
        "commanded.stream_uuid": Map.get(meta, :stream_uuid),
        "commanded.subscription_name": Map.get(meta, :subscription_name),
        "commanded.start_from": inspect(Map.get(meta, :start_from))
      ]
  end

  # unsubscribe has subscription
  defp build_attributes(:unsubscribe, meta) do
    base_attributes(meta)
  end

  # delete_subscription has subscribe_to, handler_name
  defp build_attributes(:delete_subscription, meta) do
    base_attributes(meta) ++
      [
        "commanded.subscribe_to": inspect(Map.get(meta, :subscribe_to)),
        "commanded.handler_name": Map.get(meta, :handler_name)
      ]
  end

  # read_snapshot and delete_snapshot have source_uuid
  defp build_attributes(action, meta) when action in [:read_snapshot, :delete_snapshot] do
    base_attributes(meta) ++
      [
        "commanded.source_uuid": Map.get(meta, :source_uuid)
      ]
  end

  # record_snapshot has snapshot
  defp build_attributes(:record_snapshot, meta) do
    base_attributes(meta) ++
      [
        "commanded.snapshot_source_uuid": get_in(meta, [:snapshot, :source_uuid]),
        "commanded.snapshot_version": get_in(meta, [:snapshot, :source_version])
      ]
  end

  # adapter and fallback
  defp build_attributes(_action, meta) do
    base_attributes(meta)
  end

  defp base_attributes(meta) do
    [
      "commanded.application": Map.get(meta, :application)
    ]
  end

  def handle_stop(_event, _measurements, meta, _) do
    ctx = OpentelemetryTelemetry.set_current_telemetry_span(@tracer_id, meta)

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
end
