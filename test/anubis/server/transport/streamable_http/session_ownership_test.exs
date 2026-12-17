defmodule Anubis.Server.Transport.StreamableHTTP.SessionOwnershipTest do
  use Anubis.MCP.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias Anubis.Server.Registry
  alias Anubis.Server.Supervisor, as: ServerSupervisor
  alias Anubis.Server.Transport.StreamableHTTP
  alias Anubis.Server.Transport.StreamableHTTP.Plug, as: StreamableHTTPPlug
  alias Anubis.Test.MockSessionStore

  @moduletag capture_log: true

  setup do
    task_sup = Registry.task_supervisor_name(StubServer)
    start_supervised!({Task.Supervisor, name: task_sup})

    stub_transport = Registry.transport_name(StubServer, StubTransport)
    start_supervised!({StubTransport, name: stub_transport})

    registry_name = Registry.registry_name(StubServer)
    start_supervised!({Registry.Local, name: registry_name})
    start_supervised!({Elixir.Registry, keys: :unique, name: Registry.naming_registry_name(registry_name)})

    session_sup = Registry.session_supervisor_name(StubServer)
    start_supervised!({DynamicSupervisor, name: session_sup, strategy: :one_for_one})

    :persistent_term.put({ServerSupervisor, StubServer, :session_config}, %{
      server_module: StubServer,
      registry_mod: Registry.Local,
      transport: [layer: StubTransport, name: stub_transport],
      session_idle_timeout: nil,
      timeout: 30_000,
      task_supervisor: task_sup
    })

    on_exit(fn -> :persistent_term.erase({ServerSupervisor, StubServer, :session_config}) end)

    http_transport = Registry.transport_name(StubServer, :streamable_http)
    start_supervised!({StreamableHTTP, server: StubServer, name: http_transport, task_supervisor: task_sup})

    opts = StreamableHTTPPlug.init(server: StubServer, session_principal: &principal/1)

    %{opts: opts, session_sup: session_sup}
  end

  defp principal(conn), do: conn.assigns[:principal]

  defp initialize(opts, principal, headers \\ []) do
    body =
      JSON.encode!(%{
        "jsonrpc" => "2.0",
        "id" => 1,
        "method" => "initialize",
        "params" => %{
          "protocolVersion" => "2025-03-26",
          "clientInfo" => %{"name" => "Test", "version" => "1.0"},
          "capabilities" => %{}
        }
      })

    headers
    |> Enum.reduce(post_conn(body, principal), fn {k, v}, conn -> put_req_header(conn, k, v) end)
    |> StreamableHTTPPlug.call(opts)
  end

  defp ping(opts, session_id, principal) do
    body = JSON.encode!(%{"jsonrpc" => "2.0", "id" => 2, "method" => "ping", "params" => %{}})

    body
    |> post_conn(principal)
    |> put_req_header("mcp-session-id", session_id)
    |> StreamableHTTPPlug.call(opts)
  end

  defp post_conn(body, principal) do
    :post
    |> conn("/", body)
    |> put_req_header("content-type", "application/json")
    |> put_req_header("accept", "application/json")
    |> assign(:principal, principal)
  end

  defp session_count(session_sup), do: DynamicSupervisor.count_children(session_sup).active

  describe "session ids" do
    test "initialize mints a strong random id and returns it", %{opts: opts} do
      conn = initialize(opts, "alice")

      assert conn.status == 200
      assert [session_id] = get_resp_header(conn, "mcp-session-id")
      assert "session_" <> encoded = session_id
      assert {:ok, bytes} = Base.url_decode64(encoded, padding: false)
      assert byte_size(bytes) == 32
    end

    test "initialize ignores a session id the client supplies", %{opts: opts, session_sup: session_sup} do
      conn = initialize(opts, "alice", [{"mcp-session-id", "chosen-by-client"}])

      assert conn.status == 200
      assert [session_id] = get_resp_header(conn, "mcp-session-id")
      assert session_id != "chosen-by-client"
      assert session_count(session_sup) == 1

      assert ping(opts, "chosen-by-client", "alice").status == 404
    end

    test "a request with an un-issued session id starts no session", %{opts: opts, session_sup: session_sup} do
      conn = ping(opts, "never-issued", "alice")

      assert conn.status == 404
      assert session_count(session_sup) == 0
    end
  end

  describe "principal persistence" do
    test "the session reports its principal and serializes it", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")
      {:ok, pid} = Registry.Local.lookup_session(Registry.registry_name(StubServer), session_id)

      assert Anubis.Server.Session.principal(pid) == "alice"

      state = :sys.get_state(pid)
      serialized = Anubis.Server.Session.to_serializable(state)

      assert serialized.principal == "alice"

      assert %{principal: "alice"} =
               serialized |> JSON.encode!() |> JSON.decode!() |> Anubis.Server.Session.from_serializable()
    end
  end

  describe "session ownership" do
    test "the principal that initialized the session can keep using it", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")

      assert ping(opts, session_id, "alice").status == 200
    end

    test "a different principal is rejected on an existing session", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")

      conn = ping(opts, session_id, "mallory")

      assert conn.status == 404
      assert conn.resp_body =~ "Session not found"
    end

    test "a request with no principal is rejected on an owned session", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")

      assert ping(opts, session_id, nil).status == 404
    end

    test "a different principal cannot delete the session", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")

      conn =
        :delete
        |> conn("/")
        |> assign(:principal, "mallory")
        |> put_req_header("mcp-session-id", session_id)
        |> StreamableHTTPPlug.call(opts)

      assert conn.status == 404
      assert ping(opts, session_id, "alice").status == 200
    end

    test "a different principal cannot open the session's stream", %{opts: opts} do
      [session_id] = opts |> initialize("alice") |> get_resp_header("mcp-session-id")

      conn =
        :get
        |> conn("/")
        |> assign(:principal, "mallory")
        |> put_req_header("accept", "text/event-stream")
        |> put_req_header("mcp-session-id", session_id)
        |> StreamableHTTPPlug.call(opts)

      assert conn.status == 404
    end

    test "without a configured principal every request shares the nil principal" do
      opts = StreamableHTTPPlug.init(server: StubServer)

      [session_id] = opts |> initialize(nil) |> get_resp_header("mcp-session-id")

      assert ping(opts, session_id, "anyone").status == 200
    end
  end

  describe "sessions persisted in a session store" do
    setup %{opts: opts} do
      start_supervised!(MockSessionStore)
      MockSessionStore.reset!()

      key = {ServerSupervisor, StubServer, :session_config}
      :persistent_term.put(key, Map.put(:persistent_term.get(key), :session_store, {MockSessionStore, []}))

      %{opts: opts}
    end

    defp save_stored(session_id, state) do
      :ok = MockSessionStore.save(session_id, Map.merge(%{"initialized" => true}, state), [])
    end

    defp stream_or_delete(method, opts, session_id, principal) do
      method
      |> conn("/")
      |> assign(:principal, principal)
      |> put_req_header("accept", "text/event-stream")
      |> put_req_header("mcp-session-id", session_id)
      |> StreamableHTTPPlug.call(opts)
    end

    test "the owning principal restores it", %{opts: opts, session_sup: session_sup} do
      save_stored("stored-session", %{"principal" => "alice"})

      assert ping(opts, "stored-session", "alice").status == 200
      assert session_count(session_sup) == 1
    end

    test "a different principal cannot restore it", %{opts: opts, session_sup: session_sup} do
      save_stored("stored-session", %{"principal" => "alice"})

      conn = ping(opts, "stored-session", "mallory")

      assert conn.status == 404
      assert conn.resp_body =~ "Session not found"
      assert session_count(session_sup) == 0
    end

    test "a different principal cannot open its stream or delete it", %{opts: opts} do
      save_stored("stored-session", %{"principal" => "alice"})

      assert stream_or_delete(:get, opts, "stored-session", "mallory").status == 404
      assert stream_or_delete(:delete, opts, "stored-session", "mallory").status == 404
      assert {:ok, _state} = MockSessionStore.load("stored-session", [])
    end

    test "a row saved without a principal is not restored for an identified request", %{
      opts: opts,
      session_sup: session_sup
    } do
      save_stored("legacy-session", %{})

      assert ping(opts, "legacy-session", "alice").status == 404
      assert stream_or_delete(:get, opts, "legacy-session", "alice").status == 404
      assert session_count(session_sup) == 0
    end
  end
end
