defmodule OpentelemetryCommanded.AggregateTest do
  use OpentelemetryCommanded.CommandedCase, async: false

  import ExUnit.CaptureLog

  alias OpentelemetryCommanded.DummyApp.Commands, as: C

  describe "dispatch command when Telemetry attached" do
    setup _ do
      case OpentelemetryCommanded.Aggregate.setup() do
        :ok -> :ok
        {:error, :already_exists} -> :ok
      end
    end

    test "Success should create span", context do
      :ok = app_dispatch(context, %C.Ok{id: "ACC123"})

      assert_receive {:span,
                      span(
                        name: "commanded.aggregate.execute",
                        span_id: aggregate_span_id,
                        kind: :consumer,
                        parent_span_id: parent_span_id,
                        attributes: attributes
                      )}

      # Get parent span to ensure context has been propagated across the process
      assert_receive {:span, span(name: parent_span_name, span_id: ^parent_span_id)}

      assert parent_span_name in [
               "opentelemetry_commanded.test",
               "commanded.application.dispatch"
             ]

      attributes = :otel_attributes.map(attributes)

      has_basic_attributes!(attributes, context.correlation_id)

      assert match?(
               %{
                 "commanded.command": OpentelemetryCommanded.DummyApp.Commands.Ok
               },
               attributes
             )

      assert attributes[:"commanded.event_count"] == 1

      assert attributes[:"commanded.events"] == [
               "Elixir.OpentelemetryCommanded.DummyApp.Events.OkEvent"
             ]

      assert is_integer(attributes[:"commanded.execution.duration_ms"])
      assert attributes[:"commanded.execution.duration_ms"] >= 0

      # Assert child span was created for the emitted event
      assert_receive {:span,
                      span(
                        name: "commanded.event.emitted",
                        parent_span_id: ^aggregate_span_id,
                        attributes: child_attributes
                      )}

      child_attributes = :otel_attributes.map(child_attributes)

      assert child_attributes[:"commanded.event_type"] ==
               "Elixir.OpentelemetryCommanded.DummyApp.Events.OkEvent"

      assert child_attributes[:"commanded.aggregate_uuid"] == "ACC123"
    end

    test "Error should create span with error set", context do
      _log =
        capture_log(fn ->
          # TODO: shouldn't be same command as for application_test
          {:error, "some error"} =
            app_dispatch(context, %C.Error{id: "ACC123", message: "some error"})
        end)

      assert_receive {:span,
                      span(
                        name: "commanded.aggregate.execute",
                        kind: :consumer,
                        status: {:status, :error, exception_message},
                        attributes: attributes
                      )}

      attributes = :otel_attributes.map(attributes)

      has_basic_attributes!(attributes, context.correlation_id)

      assert match?(
               %{
                 "commanded.command": OpentelemetryCommanded.DummyApp.Commands.Error
               },
               attributes
             )

      assert exception_message =~ "some error"

      assert attributes[:"commanded.event_count"] == 0
      assert attributes[:"commanded.events"] == []
      assert is_integer(attributes[:"commanded.execution.duration_ms"])
      assert attributes[:"commanded.execution.duration_ms"] >= 0

      # No events emitted on error, so no child spans
      refute_receive {:span, span(name: "commanded.event.emitted")}, 100
    end

    test "Exception should create span with error set", context do
      _log =
        capture_log(fn ->
          {:error, %RuntimeError{message: "some error"}} =
            app_dispatch(context, %C.RaiseException{id: "ACC123", message: "some error"})
        end)

      assert_receive {:span,
                      span(
                        name: "commanded.aggregate.execute",
                        kind: :consumer,
                        status: {:status, :error, exception_message},
                        attributes: attributes,
                        events: events
                      )}

      attributes = :otel_attributes.map(attributes)

      has_basic_attributes!(attributes, context.correlation_id)

      assert match?(
               %{
                 "commanded.command":
                   OpentelemetryCommanded.DummyApp.Commands.RaiseException
               },
               attributes
             )

      assert exception_message =~ "some error"

      [
        event(
          name: "exception",
          attributes: event_attributes
        )
      ] = :otel_events.list(events)

      event_attributes = :otel_attributes.map(event_attributes)

      assert match?(
               %{
                 "exception.message" => "some error",
                 "exception.stacktrace" => _,
                 "exception.type" => "Elixir.RuntimeError"
               },
               event_attributes
             )

      stack_trace = event_attributes["exception.stacktrace"]
      assert stack_trace =~ "OpentelemetryCommanded.DummyApp.Handler.handle/2"

      assert is_integer(attributes[:"commanded.execution.duration_ms"])
      assert attributes[:"commanded.execution.duration_ms"] >= 0
    end
  end

  defp has_basic_attributes!(attributes, correlation_id) do
    assert match?(
             %{
               "commanded.aggregate_uuid": "ACC123",
               "commanded.aggregate_version": 0,
               "commanded.application": OpentelemetryCommanded.DummyApp.App,
               "commanded.causation_id": _,
               "commanded.command": _,
               "commanded.correlation_id": ^correlation_id,
               "commanded.function": :handle,
               "messaging.conversation_id": ^correlation_id,
               "messaging.destination": OpentelemetryCommanded.DummyApp.Handler,
               "messaging.destination_kind": "aggregate",
               "messaging.message_id": _,
               "messaging.operation": "receive",
               "messaging.system": "commanded"
             },
             attributes
           )
  end
end
