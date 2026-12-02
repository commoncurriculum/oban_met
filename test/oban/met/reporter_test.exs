defmodule Oban.Met.ReporterTest do
  use Oban.Met.Case

  alias Oban.{Job, Notifier}
  alias Oban.Met.{Repo, Reporter}

  @name Oban.Reporter

  setup :start_supervised_oban

  describe "checkups" do
    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "reporting queried counts", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name})

      changesets =
        for queue <- ~w(alpha gamma), worker <- ~w(Worker.A Worker.B) do
          Job.new(%{}, queue: queue, worker: worker)
        end

      # Queue discovery walks states independently, so include a queue that only has completed jobs.
      completed = Job.new(%{}, queue: "delta", state: "completed", worker: "Worker.A")

      Oban.insert_all(conf.name, [completed | changesets])

      Notifier.listen(conf.name, [:metrics])
      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, payload}

      assert %{"name" => _, "node" => "worker.1"} = payload
      assert %{"metrics" => metrics, "time" => _} = payload

      assert ~w(full_count) = utake(metrics, "series")
      assert ~w(available completed) = utake(metrics, "state")
      assert ~w(alpha delta gamma) = utake(metrics, "queue")
    end

    @tag oban_opts: [peer: Oban.Peers.Isolated, prefix: "private", testing: :disabled]
    test "reporting queried counts for an alternate prefix", %{conf: conf} do
      Repo.query!("ALTER TABLE oban_jobs RENAME TO _oban_jobs", [])

      pid = start_supervised!({Reporter, conf: conf, name: @name, estimate_limit: 0})

      Oban.insert!(conf.name, Job.new(%{}, queue: "alpha", worker: "Worker.A"))
      Oban.insert!(conf.name, Job.new(%{}, queue: "gamma", worker: "Worker.B"))

      Notifier.listen(conf.name, [:metrics])

      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, %{"metrics" => metrics}}

      assert "available" in utake(metrics, "state")
      assert ~w(alpha gamma) = utake(metrics, "queue")
    after
      Repo.query!("ALTER TABLE _oban_jobs RENAME TO oban_jobs", [])
    end

    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "wrapping each checkpoint's queries in a plugin span", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name})

      attach_span_handler(pid)
      send(pid, :checkpoint)

      assert {[{:start, start_meta} | queries], stop_meta} = receive_span(1_000)

      assert %{conf: ^conf, plugin: Reporter} = start_meta
      assert [_ | _] = queries
      assert Enum.all?(queries, &match?({:query, %{repo: Repo}}, &1))
      assert %{conf: ^conf, plugin: Reporter} = stop_meta
      refute Map.has_key?(stop_meta, :error)
    end

    @tag :capture_log
    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "recording a failed checkpoint's error in the span's stop metadata", %{conf: conf} do
      broken = fn _prefix -> "SELECT broken(" end

      pid = start_supervised!({Reporter, conf: conf, name: @name, estimate_function: broken})

      attach_span_handler(pid)
      send(pid, :checkpoint)

      assert {[{:start, _} | _], stop_meta} = receive_span(15_000)

      assert %{conf: ^conf, plugin: Reporter, error: %Postgrex.Error{}} = stop_meta
    end

    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "resetting checks without any updated counts", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name})

      Notifier.listen(conf.name, [:metrics])

      job = Oban.insert!(conf.name, Job.new(%{}, queue: :alpha, worker: Worker.A))

      send(pid, :checkpoint)
      assert_receive {:notification, :metrics, %{"metrics" => metrics}}

      assert [%{"data" => [1]}] = utake(metrics, "value")

      Oban.Repo.delete!(conf, job)

      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, %{"metrics" => []}}
    end

    @tag oban_opts: [peer: Oban.Peers.Disabled]
    test "skipping checks when the instance is a follower", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name})

      attach_span_handler(pid)
      Notifier.listen(conf.name, [:metrics])
      send(pid, :checkpoint)

      refute_receive {:notification, :metrics, _}, 20

      :sys.get_state(pid)
      refute_received {:start, _}
    end

    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "skipping estimate function creation without auto_migrate", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name, auto_migrate: false})

      Notifier.listen(conf.name, [:metrics])
      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, _}

      assert %{rows: [[false]]} =
               Repo.query!(
                 "SELECT EXISTS(SELECT * FROM pg_proc WHERE proname = 'oban_count_estimate')",
                 []
               )
    end

    @tag oban_opts: [peer: Oban.Peers.Isolated, testing: :disabled]
    test "installing a custom estimate function via :estimate_function", %{conf: conf} do
      builder = fn prefix ->
        """
        CREATE OR REPLACE FUNCTION #{prefix}.oban_count_estimate(state text, queue text)
        RETURNS integer AS $$ SELECT 42 $$ LANGUAGE sql
        """
      end

      # estimate_limit: 0 routes every state through the estimate path.
      pid =
        start_supervised!(
          {Reporter, conf: conf, name: @name, estimate_limit: 0, estimate_function: builder}
        )

      Oban.insert!(conf.name, Job.new(%{}, queue: "alpha", worker: "Worker.A"))

      Notifier.listen(conf.name, [:metrics])
      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, %{"metrics" => metrics}}

      assert ~w(alpha) = utake(metrics, "queue")
      assert [%{"data" => [42]}] = utake(metrics, "value")
    end

    @tag lite: true
    @tag oban_opts: [engine: Oban.Engines.Lite, repo: Oban.Met.LiteRepo, testing: :disabled]
    test "reporting estimates for the Lite engine", %{conf: conf} do
      pid = start_supervised!({Reporter, conf: conf, name: @name, estimate_limit: 0})

      Oban.insert!(conf.name, Job.new(%{}, queue: "alpha", worker: "Worker.A"))
      Oban.insert!(conf.name, Job.new(%{}, queue: "gamma", worker: "Worker.B"))

      Notifier.listen(conf.name, [:metrics])
      send(pid, :checkpoint)

      assert_receive {:notification, :metrics, %{"metrics" => metrics}}

      assert "available" in utake(metrics, "state")
      assert ~w(alpha gamma) = utake(metrics, "queue")
    end
  end

  defp attach_span_handler(reporter) do
    test = self()
    handler = make_ref()

    events = [[:oban, :plugin, :start], [:oban, :plugin, :stop], [:oban, :met, :repo, :query]]

    :telemetry.attach_many(
      handler,
      events,
      fn
        event, _measure, meta, _ when self() == reporter -> send(test, {List.last(event), meta})
        _event, _measure, _meta, _ -> :ok
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp receive_span(timeout, events \\ []) do
    receive do
      {:stop, meta} ->
        {Enum.reverse(events), meta}

      {event, meta} when event in [:start, :query] ->
        receive_span(timeout, [{event, meta} | events])
    after
      timeout -> flunk("no stop event after #{inspect(Enum.reverse(events))}")
    end
  end

  defp utake(metrics, key) do
    metrics
    |> Enum.map(& &1[key])
    |> :lists.usort()
  end
end
