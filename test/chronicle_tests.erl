%% @author Couchbase <info@couchbase.com>
%% @copyright 2021 Couchbase, Inc.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%      http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%
-module(chronicle_tests).

-include_lib("eunit/include/eunit.hrl").
-include("chronicle.hrl").

-export([debug_log/4, ttl_test_expire_updates/2,
         ttl_retry_test_expire_updates/2,
         ttl_takeover_touch_test_expire_updates/2]).

debug_log(Level, Fmt, Args, _Info) ->
    Time = format_time(os:timestamp()),
    ?debugFmt("~s [~p|~p] " ++ Fmt, [Time, Level, ?PEER() | Args]).

format_time(Time) ->
    LocalTime = calendar:now_to_local_time(Time),
    UTCTime = calendar:now_to_universal_time(Time),

    {{Year, Month, Day}, {Hour, Minute, Second}} = LocalTime,
    Millis = erlang:element(3, Time) div 1000,
    TimeHdr0 = io_lib:format("~B-~2.10.0B-~2.10.0BT~2.10.0B:"
                             "~2.10.0B:~2.10.0B.~3.10.0B",
                             [Year, Month, Day, Hour, Minute, Second, Millis]),
    [TimeHdr0 | get_timezone_hdr(LocalTime, UTCTime)].

get_timezone_hdr(LocalTime, UTCTime) ->
    case get_timezone_offset(LocalTime, UTCTime) of
        utc ->
            "Z";
        {Sign, DiffH, DiffM} ->
            io_lib:format("~s~2.10.0B:~2.10.0B", [Sign, DiffH, DiffM])
    end.

%% Return offset of local time zone w.r.t UTC
get_timezone_offset(LocalTime, UTCTime) ->
    %% Do the calculations in terms of # of seconds
    DiffInSecs = calendar:datetime_to_gregorian_seconds(LocalTime) -
        calendar:datetime_to_gregorian_seconds(UTCTime),
    case DiffInSecs =:= 0 of
        true ->
            %% UTC
            utc;
        false ->
            %% Convert back to hours and minutes
            {DiffH, DiffM, _ } = calendar:seconds_to_time(abs(DiffInSecs)),
            case DiffInSecs < 0 of
                true ->
                    %% Time Zone behind UTC
                    {"-", DiffH, DiffM};
                false ->
                    %% Time Zone ahead of UTC
                    {"+", DiffH, DiffM}
            end
    end.

simple_test_() ->
    Nodes = [a, b, c, d],

    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     fun () -> simple_test__(Nodes) end}.

setup_vnet(Nodes) ->
    {ok, _} = vnet:start_link(Nodes),
    lists:map(
      fun (N) ->
              {ok, Sup} =
                  rpc_node(
                    N, fun () ->
                               prepare_vnode_dir(),
                               chronicle_env:set_env(logger_function,
                                                     {?MODULE, debug_log}),
                               _ = application:load(chronicle),
                               ok = chronicle_env:setup(),

                               {ok, P} = chronicle_sup:start_link(),
                               unlink(P),
                               {ok, P}
                       end),
              Sup
      end, Nodes).

get_tmp_dir() ->
    {ok, BaseDir} = file:get_cwd(),
    filename:join(BaseDir, "tmp").

get_vnode_dir() ->
    Node = ?PEER(),
    filename:join(get_tmp_dir(), Node).

prepare_vnode_dir() ->
    Dir = get_vnode_dir(),
    ok = chronicle_utils:delete_recursive(Dir),
    ok = chronicle_utils:mkdir_p(Dir),
    chronicle_env:set_env(data_dir, Dir).

teardown_vnet(Sups) ->
    ok = chronicle_utils:clear_blackholes(),
    lists:foreach(
      fun (Sup) ->
              %% Supervisors are gen_server-s under the hood, hence the
              %% following works. Can't simply an exit signal, because it'll
              %% get ignored.
              gen_server:stop(Sup)
      end, Sups),
    vnet:stop().

add_voters(ViaNode, Voters) ->
    PreClusterInfo = rpc_node(ViaNode, fun chronicle:get_cluster_info/0),
    ok = rpc_nodes(Voters,
                   fun () ->
                           ok = chronicle:prepare_join(PreClusterInfo)
                   end),
    ok = rpc_node(ViaNode,
                  fun () ->
                          chronicle:add_voters(Voters)
                  end),
    PostClusterInfo = rpc_node(ViaNode, fun chronicle:get_cluster_info/0),
    ok = rpc_nodes(Voters,
                   fun () ->
                           ok = chronicle:join_cluster(PostClusterInfo)
                   end).

simple_test__(Nodes) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          chronicle:provision(Machines)
                  end),

    OtherNodes = Nodes -- [a],
    add_voters(a, OtherNodes),

    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:remove_peer(d),
                          Voters = chronicle:get_voters(),
                          ?DEBUG("Voters: ~p", [Voters]),

                          ok = chronicle_failover:failover([a, b],
                                                           pending_failover)
                  end),

    ok = vnet:disconnect(a, c),
    ok = vnet:disconnect(a, d),
    ok = vnet:disconnect(b, c),
    ok = vnet:disconnect(b, d),

    ok = rpc_node(b,
                  fun () ->
                          {ok, {pending_failover, _}} =
                              chronicle_kv:get(kv, '$failover_opaque',
                                               #{read_consistency => quorum}),
                          {ok, _} = chronicle_kv:delete(kv, pending_failover),

                          {ok, Rev} = chronicle_kv:add(kv, a, b),
                          {error, {conflict, _}} = chronicle_kv:add(kv, a, c),
                          {ok, {b, _}} = chronicle_kv:get(kv, a),
                          {ok, Rev2} = chronicle_kv:set(kv, a, c, Rev),
                          {error, _} = chronicle_kv:set(kv, a, d, Rev),
                          {ok, _} = chronicle_kv:set(kv, b, d),
                          {error, _} = chronicle_kv:delete(kv, a, Rev),
                          {ok, _} = chronicle_kv:delete(kv, a, Rev2),

                          {error, not_found} = chronicle_kv:get(kv, a,
                                                                #{read_consistency => quorum}),

                          {ok, _} = chronicle_kv:multi(kv,
                                                       [{set, a, 84},
                                                        {set, c, 42}]),
                          {error, {conflict, _}} =
                              chronicle_kv:multi(kv,
                                                 [{set, a, 1234, Rev2}]),

                          {ok, _, blah} =
                              chronicle_kv:transaction(
                                kv, [a, c],
                                fun (#{a := {A, _}, c := {C, _}}) ->
                                        84 = A,
                                        42 = C,
                                        {commit, [{set, a, A+1},
                                                  {delete, c}], blah}
                                end,
                                #{read_consistency => quorum}),

                          {ok, _} =
                              chronicle_kv:txn(
                                kv,
                                fun (Txn) ->
                                        case chronicle_kv:txn_get(a, Txn) of
                                            {ok, {A, _}} ->
                                                #{b := {B, _}} = Vs = chronicle_kv:txn_get_many([b, c], Txn),
                                                error = maps:find(c, Vs),
                                                85 = A,
                                                d = B,

                                                {commit, [{set, c, 42}]};
                                            {error, not_found} ->
                                                {abort, aborted}
                                        end
                                end),

                          {ok, {Snap, SnapRev}} =
                              chronicle_kv:get_snapshot(kv, [a, b, c]),
                          {85, _} = maps:get(a, Snap),
                          {d, _} = maps:get(b, Snap),
                          {42, _} = maps:get(c, Snap),

                          %% Snap and SnapRev are bound above
                          {ok, {Snap, SnapRev}} =
                              chronicle_kv:ro_txn(
                                kv,
                                fun (Txn) ->
                                        chronicle_kv:txn_get_many(
                                          [a, b, c], Txn)
                                end),

                          {ok, {42, _}} = chronicle_kv:get(kv, c),

                          {ok, _} = chronicle_kv:update(kv, a, fun (V) -> V+1 end),
                          {ok, {86, _}} = chronicle_kv:get(kv, a),

                          {ok, _} = chronicle_kv:set(kv, c, 1234),
                          {ok, _} = chronicle_kv:set(kv, d, 4321),
                          {ok, _} =
                              chronicle_kv:rewrite(
                                kv,
                                fun (Key, Value) ->
                                        case Key of
                                            a ->
                                                {update, 87};
                                            b ->
                                                {update, new_b, Value};
                                            c ->
                                                delete;
                                            _ ->
                                                keep
                                        end
                                end),

                          {ok, {d, _}} = chronicle_kv:get(kv, new_b),
                          {error, not_found} = chronicle_kv:get(kv, b),
                          {error, not_found} = chronicle_kv:get(kv, c),

                          ?assertError({bad_updates, _},
                                       chronicle_kv:transaction(
                                         kv, [a],
                                         fun (_) ->
                                                 {commit, sldkjflk}
                                         end)),

                          ?assertError({bad_updates, _},
                                       chronicle_kv:transaction(
                                         kv, [a],
                                         fun (_) ->
                                                 {commit, sldkjflk, extra}
                                         end)),

                          ?assertError({bad_updates, _},
                                       chronicle_kv:transaction(
                                         kv, [a],
                                         fun (_) ->
                                                 {commit, [sldkjflk], extra}
                                         end)),

                          ?assertError({bad_updates, _},
                                       chronicle_kv:transaction(
                                         kv, [a],
                                         fun (_) ->
                                                 {commit, [{set, {sldkjflk,v}}]}
                                         end)),

                          ok
                  end),

    timer:sleep(1000),


    ?debugFmt("~nStates:~n~p~n",
              [[{N, rpc_node(N, fun () ->
                                        chronicle_agent:get_metadata()
                                end)} || N <- Nodes]]),

    ?debugFmt("~nLogs:~n~p~n",
              [[{N, rpc_node(N, fun () ->
                                        chronicle_agent:get_log()
                                end)} || N <- Nodes]]),

    ?debugFmt("~nKV snapshots:~n~p~n",
              [[{N, rpc_node(N, fun () ->
                                        chronicle_kv:get_full_snapshot(kv)
                                end)} || N <- [a, b]]]),

    ok.

rpc_node(Node, Fun) ->
    vnet:rpc(Node, erlang, apply, [Fun, []]).

rpc_nodes(Nodes, Fun) ->
    lists:foreach(
      fun (N) ->
              ok = rpc_node(N, Fun)
      end, Nodes).

leader_transfer_test_() ->
    Nodes = [a, b],

    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 20, fun () -> leader_transfer_test__(Nodes) end}}.

leader_transfer_test__(Nodes) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          chronicle:provision(Machines)
                  end),
    add_voters(a, Nodes -- [a]),
    {ok, Leader} =
        rpc_node(a,
                 fun () ->
                         {L, _} = chronicle_leader:wait_for_leader(),
                         {ok, L}
                 end),

    [OtherNode] = Nodes -- [Leader],

    ok = rpc_node(
           OtherNode,
           fun () ->
                   RPid =
                       spawn_link(fun () ->
                                          timer:sleep(rand:uniform(500)),
                                          ok = chronicle:remove_peer(Leader)
                                  end),

                   Pids =
                       [spawn_link(
                          fun () ->
                                  timer:sleep(rand:uniform(500)),
                                  {ok, _} = chronicle_kv:set(kv, I, 2*I)
                          end) || I <- lists:seq(1, 20000)],

                   lists:foreach(
                     fun (Pid) ->
                             ok = chronicle_utils:wait_for_process(Pid, 100000)
                     end, [RPid | Pids])
           end),

    ok.

ttl_test_() ->
    Nodes = [a, b, c],

    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 60, fun () -> ttl_test__(Nodes) end}}.

ttl_test__(Nodes) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          chronicle:provision(Machines)
                  end),
    add_voters(a, Nodes -- [a]),
    {ok, Leader} =
        rpc_node(a,
                 fun () ->
                         {L, _} = chronicle_leader:wait_for_leader(),
                         {ok, L}
                 end),

    ok = rpc_node(
           Leader,
           fun () ->
                   Start = erlang:monotonic_time(millisecond),
                   {ok, _} = chronicle_kv:set(kv, expires, 1, any,
                                              #{ttl => 500}, #{}),
                   {ok, _} = chronicle_kv:add(kv, overwritten, 1,
                                              #{ttl => 500}, #{}),
                   {ok, _} = chronicle_kv:set(kv, overwritten, 2),
                   {ok, _} = chronicle_kv:set(kv, extended, 1, any,
                                              #{ttl => 500}, #{}),
                   {ok, _} = chronicle_kv:set(kv, extended, 2, any,
                                              #{ttl => 60000}, #{}),
                   {ok, _} = chronicle_kv:set(kv, rewritten, 1, any,
                                              #{ttl => 500}, #{}),
                   {ok, _} = chronicle_kv:multi(
                               kv, [{add, multi, 1, #{ttl => 500}}]),
                   {ok, _} = chronicle_kv:txn(
                               kv,
                               fun (_) ->
                                       {commit, [{set, txn, 1,
                                                  #{ttl => 500}}]}
                               end),
                   {ok, _} = chronicle_kv:rewrite(
                               kv,
                               fun (rewritten, V) ->
                                       {update, V + 1};
                                   (_, _) ->
                                       keep
                               end),

                   %% Key options are only visible to readers in full snapshots
                   {ok, {1, _}} = chronicle_kv:get(kv, expires),
                   {ok, {Snapshot, _}} = chronicle_kv:get_full_snapshot(kv),
                   {1, _, #{ttl := 500}} = maps:get(expires, Snapshot),
                   {ok, {#{multi := {1, _}}, _}} =
                       chronicle_kv:get_snapshot(kv, [multi]),

                   %% Transactions can read them
                   {ok, {{{ok, #{ttl := 60000}}, {ok, #{}}}, _}} =
                       chronicle_kv:ro_txn(
                         kv,
                         fun (Txn) ->
                                 {chronicle_kv:txn_get_key_opts(extended, Txn),
                                  chronicle_kv:txn_get_key_opts(overwritten,
                                                                Txn)}
                         end),
                   {ok, {{error, not_found}, _}} =
                       chronicle_kv:ro_txn(
                         kv,
                         fun (Txn) ->
                                 chronicle_kv:txn_get_key_opts(missing, Txn)
                         end),

                   ?assertError({bad_key_opts, _},
                                chronicle_kv:set(kv, bad, 1, any,
                                                 #{ttl => 0}, #{})),
                   ?assertError({bad_key_opts, _},
                                chronicle_kv:add(kv, bad, 1,
                                                 #{tll => 1000}, #{})),
                   ?assertError({bad_key_opts, _},
                                chronicle_kv:multi(
                                  kv, [{add, bad, 1, #{ttl => 0}}])),
                   ?assertError({bad_updates, _},
                                chronicle_kv:txn(
                                  kv,
                                  fun (_) ->
                                          {commit, [{set, bad, 1,
                                                     #{ttl => -1}}]}
                                  end)),

                   %% A ttl over the max_ttl setting is refused
                   ok = chronicle_settings:set_local_settings(
                          #{{chronicle_kv, kv, max_ttl} => 1000}),
                   ?assertError({bad_key_opts, _},
                                chronicle_kv:set(kv, bad, 1, any,
                                                 #{ttl => 1001}, #{})),
                   ?assertError({bad_key_opts, _},
                                chronicle_kv:multi(
                                  kv, [{set, bad, 1, #{ttl => 1001}}])),
                   ?assertError({bad_key_opts, _},
                                chronicle_kv:txn(
                                  kv,
                                  fun (_) ->
                                          {commit, [{set, bad, 1,
                                                     #{ttl => 1001}}]}
                                  end)),
                   ok = chronicle_settings:set_local_settings(#{}),
                   {error, not_found} = chronicle_kv:get(kv, bad),

                   ok = wait_for_keys_gone([expires, multi, txn, rewritten],
                                           10000),
                   ?assert(erlang:monotonic_time(millisecond) - Start >= 500),

                   {ok, {2, _}} = chronicle_kv:get(kv, overwritten),
                   {ok, {2, _}} = chronicle_kv:get(kv, extended),

                   ok
           end),

    %% A handler can change other keys in the same transaction as the expiry
    ok = rpc_nodes(Nodes,
                   fun () ->
                           chronicle_env:set_env(
                             kv_expire_handlers,
                             #{kv => {?MODULE, ttl_test_expire_updates}})
                   end),
    ok = rpc_node(
           Leader,
           fun () ->
                   {ok, _} = chronicle_kv:set(kv, handled, 1, any,
                                              #{ttl => 500}, #{}),
                   ok = wait_for_keys_gone([handled], 10000),
                   {ok, {true, _}} = chronicle_kv:get(kv, {expired, handled}),
                   ok
           end),

    %% A touch from a follower is run on the leader, and keeps a key alive
    %% without a write
    [Other | _] = Nodes -- [Leader],
    ok = rpc_node(
           Other,
           fun () ->
                   {ok, {HistoryId, Seqno} = Rev} =
                       chronicle_kv:set(kv, touched, 1, any,
                                        #{ttl => 1000}, #{}),
                   {ok, _} = chronicle_kv:set(kv, untouched, 1),
                   ok = touch_for(touched, 3000),
                   {ok, {1, Rev}} =
                       chronicle_kv:get(kv, touched,
                                        #{read_consistency => quorum}),

                   {ok, #{touched := {error, {conflict, Rev}},
                          untouched := {error, no_ttl},
                          missing := {error, not_found}}} =
                       chronicle_kv:touch(
                         kv, [{touched, {HistoryId, Seqno + 1}},
                              {untouched, any},
                              {missing, any}]),

                   ok = wait_for_keys_gone([touched], 10000),
                   {ok, #{touched := {error, not_found}}} =
                       chronicle_kv:touch(kv, [{touched, Rev}]),
                   ok
           end),

    ok = rpc_node(Other,
                  fun () ->
                          {ok, _} = chronicle_kv:set(kv, takeover, 1, any,
                                                     #{ttl => 3000}, #{}),
                          ok = chronicle:remove_peer(Leader),
                          {ok, {1, _}} =
                              chronicle_kv:get(kv, takeover,
                                               #{read_consistency => quorum}),
                          ok = wait_for_keys_gone([takeover], 20000),
                          {ok, {2, _}} = chronicle_kv:get(kv, extended),

                          %% The new leader takes touches
                          {ok, _} = chronicle_kv:set(kv, retouched, 1, any,
                                                     #{ttl => 1000}, #{}),
                          ok = touch_for(retouched, 2000),
                          {ok, {1, _}} =
                              chronicle_kv:get(kv, retouched,
                                               #{read_consistency => quorum}),
                          ok
                  end).

ttl_test_expire_updates(Keys, Txn) ->
    Updates = chronicle_kv:expire_updates(Keys, Txn),
    Updates ++ [{set, {expired, Key}, true} || {expire, Key} <- Updates].

touch_for(Key, Duration) when Duration > 0 ->
    {ok, #{Key := ok}} = chronicle_kv:touch(kv, [{Key, any}]),
    timer:sleep(250),
    touch_for(Key, Duration - 250);
touch_for(_Key, _Duration) ->
    ok.

wait_for_keys_gone(Keys, Timeout) when Timeout > 0 ->
    Gone = lists:all(
             fun (Key) ->
                     {error, not_found} =:=
                         chronicle_kv:get(kv, Key,
                                          #{read_consistency => quorum})
             end, Keys),
    case Gone of
        true ->
            ok;
        false ->
            timer:sleep(100),
            wait_for_keys_gone(Keys, Timeout - 100)
    end;
wait_for_keys_gone(Keys, _Timeout) ->
    {timeout, Keys}.

ttl_retry_test_() ->
    Nodes = [a],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun (Sups) ->
             %% The handler is in the app env, so outlives the vnet
             ok = rpc_node(a,
                           fun () ->
                                   chronicle_env:set_env(kv_expire_handlers,
                                                         #{})
                           end),
             teardown_vnet(Sups)
     end,
     {timeout, 30, fun ttl_retry_test__/0}}.

%% Writes during the backoff after a failed expiry don't retry it early
ttl_retry_test__() ->
    %% Expire handlers are configured as {Mod, Fun}, so the handler finds this
    %% process by name to report each expiry attempt
    true = register(ttl_retry_test, self()),
    ok = rpc_node(
           a,
           fun () ->
                   ok = chronicle:provision([{kv, chronicle_kv, []}]),
                   chronicle_env:set_env(
                     kv_expire_handlers,
                     #{kv => {?MODULE, ttl_retry_test_expire_updates}}),
                   ok = chronicle_settings:set_local_settings(
                          #{{kv_expiry, retry_after} => 60000}),
                   {ok, _} = chronicle_kv:set(kv, failing, 1, any,
                                              #{ttl => 100}, #{}),
                   ok
           end),
    receive
        expire_attempt ->
            ok
    after 10000 ->
            error(no_expire_attempt)
    end,

    ok = rpc_node(
           a,
           fun () ->
                   lists:foreach(
                     fun (I) ->
                             {ok, _} = chronicle_kv:set(kv, {key, I}, 1, any,
                                                        #{ttl => 60000}, #{})
                     end, lists:seq(1, 10))
           end),
    receive
        expire_attempt ->
            error(early_retry)
    after 1000 ->
            ok
    end.

ttl_retry_test_expire_updates(_Keys, _Txn) ->
    ttl_retry_test ! expire_attempt,
    error(expire_failed).

ttl_takeover_touch_test_() ->
    Nodes = [a, b, c],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun (Sups) ->
             %% The handler is in the app env, so outlives the vnet
             ok = rpc_nodes(Nodes,
                            fun () ->
                                    chronicle_env:set_env(kv_expire_handlers,
                                                          #{})
                            end),
             teardown_vnet(Sups)
     end,
     {timeout, 60, fun () -> ttl_takeover_touch_test__(Nodes) end}}.

%% An expiry that a leader submits after losing its quorum must not delete a
%% key that the next leader has since touched
ttl_takeover_touch_test__(Nodes) ->
    %% Expire handlers are configured as {Mod, Fun}, so the handler finds this
    %% process by name to report the old leader's expiry
    true = register(ttl_takeover_touch_test, self()),
    ok = rpc_node(a,
                  fun () ->
                          chronicle:provision([{kv, chronicle_kv, []}])
                  end),
    add_voters(a, Nodes -- [a]),
    {ok, Leader} =
        rpc_node(a,
                 fun () ->
                         {L, _} = chronicle_leader:wait_for_leader(),
                         {ok, L}
                 end),
    [Other | _] = Others = Nodes -- [Leader],

    ok = rpc_node(Leader,
                  fun () ->
                          chronicle_env:set_env(
                            kv_expire_handlers,
                            #{kv => {?MODULE,
                                     ttl_takeover_touch_test_expire_updates}}),
                          {ok, _} = chronicle_kv:set(kv, lease, 1, any,
                                                     #{ttl => 3000}, #{}),
                          ok
                  end),

    %% The isolated leader keeps leadership until its no_quorum_timeout, so
    %% expires the key whilst the others elect a new leader
    lists:foreach(
      fun (Node) ->
              ok = vnet:disconnect(Leader, Node)
      end, Others),
    ok = rpc_node(Other,
                  fun () ->
                          ok = wait_for_other_leader(Leader, 10000),
                          {ok, #{lease := ok}} =
                              chronicle_kv:touch(kv, [{lease, any}]),
                          ok
                  end),
    receive
        expire_attempt ->
            ok
    after 10000 ->
            error(no_expire_attempt)
    end,

    %% The old leader becomes a follower once reconnected
    lists:foreach(
      fun (Node) ->
              ok = vnet:connect(Leader, Node)
      end, Others),
    {Results, Final} =
        rpc_node(Other,
                 fun () ->
                         Rs = touch_results(lease, 4000, []),
                         {Rs, chronicle_kv:get(kv, lease,
                                               #{read_consistency => quorum})}
                 end),
    ?assertEqual([], [R || R <- Results, R =/= ok]),
    ?assertMatch({ok, {1, _}}, Final).

ttl_takeover_touch_test_expire_updates(Keys, Txn) ->
    ttl_takeover_touch_test ! expire_attempt,
    chronicle_kv:expire_updates(Keys, Txn).

wait_for_other_leader(OldLeader, Timeout) when Timeout > 0 ->
    case chronicle_leader:get_leader() of
        {Leader, _} when Leader =/= OldLeader ->
            ok;
        _ ->
            timer:sleep(50),
            wait_for_other_leader(OldLeader, Timeout - 50)
    end;
wait_for_other_leader(_OldLeader, _Timeout) ->
    timeout.

touch_results(Key, Duration, Acc) when Duration > 0 ->
    {ok, #{Key := Result}} = chronicle_kv:touch(kv, [{Key, any}]),
    timer:sleep(250),
    touch_results(Key, Duration - 250, [Result | Acc]);
touch_results(_Key, _Duration, Acc) ->
    lists:reverse(Acc).

failover_recovery_test_() ->
    Nodes = [a, b, c],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 10, fun () -> failover_recovery_test__(Nodes) end}}.

failover_recovery_test__(Nodes) ->
    [Node|RestNodes] = Nodes,
    ok = rpc_node(a,
                  fun () ->
                               chronicle:provision([{kv, chronicle_kv, []}])
                  end),
    add_voters(Node, RestNodes),
    ok = rpc_node(Node,
                  fun () ->
                          {ok, _} = chronicle_kv:add(kv, a, 42),
                          ok
                  end),

    lists:foreach(
      fun (OtherNode) ->
              ok = vnet:disconnect(Node, OtherNode)
      end, RestNodes),

    {exit, timeout} =
        rpc_node(Node,
                 fun () ->
                         try
                             chronicle_kv:add(kv, b, 84,
                                              #{timeout => 100})
                         catch
                             T:E ->
                                 {T, E}
                         end
                 end),

    ok = rpc_node(Node,
                  fun () ->
                          ok = chronicle:failover([Node]),
                          {ok, {42, _}} = chronicle_kv:get(kv, a),
                          {error, not_found} = chronicle_kv:get(kv, b),
                          ok
                  end).

reprovision_test_() ->
    Nodes = [a],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 20, fun reprovision_test__/0}}.

reprovision_test__() ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines),
                          {ok, _} = chronicle_kv:set(kv, a, 42),
                          ok
                  end),
    reprovision_test_loop(100).

reprovision_test_loop(0) ->
    ok;
reprovision_test_loop(I) ->
    Child = spawn_link(
              fun Loop() ->
                      %% Sequentially consistent gets should work even during
                      %% reprovisioning.
                      {ok, _} = rpc_node(a, fun () ->
                                                    chronicle_kv:get(kv, a)
                                            end),
                      Loop()
              end),

    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:reprovision(),

                          %% Make sure writes succeed after reprovision()
                          %% returns.
                          {ok, _} = chronicle_kv:set(kv, a, 42),
                          ok
                  end),

    unlink(Child),
    chronicle_utils:terminate_and_wait(Child, shutdown),

    reprovision_test_loop(I - 1).

reprovision_rewrite_test_() ->
    Nodes = [a],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 20, fun reprovision_rewrite_test__/0}}.

reprovision_rewrite_test__() ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines),
                          {ok, _} = chronicle_kv:set(kv, a, 42),
                          ok
                  end),
    reprovision_rewrite_test_loop(100).

reprovision_rewrite_test_loop(0) ->
    ok;
reprovision_rewrite_test_loop(I) ->
    ok = rpc_node(
           a,
           fun () ->
                   ok = chronicle:reprovision(),

                   {ok, _} =
                       chronicle_kv:rewrite(
                         kv,
                         fun (_Key, Value) ->
                                 {update, Value + 1}
                         end),
                   ok
           end),
    reprovision_rewrite_test_loop(I - 1).

rewrite_raise_test_() ->
    Nodes = [a],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 5, fun rewrite_raise_test__/0}}.

rewrite_raise_test__() ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines),
                          {ok, _} = chronicle_kv:set(kv, a, 42),

                          Pid = whereis(kv),
                          ?assertError(crash,
                                       chronicle_kv:rewrite(
                                         kv,
                                         fun (_Key, Value) ->
                                                 case Value of
                                                     42 ->
                                                         error(crash);
                                                     _ ->
                                                         keep
                                                 end
                                         end)),
                          NewPid = whereis(kv),
                          ?assertEqual(NewPid, Pid),
                          ok
                  end).

partition_test_() ->
    Nodes = [a, b, c, d],

    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,

     %% TODO: currently a hefty timeout is required here because nodeup events
     %% are not produced when vnet is used. So when the partition is lifted,
     %% we have to rely on check_peers() logic in chronicle_proposer to
     %% attempt to reestablish connection to the partitioned node. But that
     %% only happens at 5 second intervals.
     {timeout, 20, fun () -> partition_test__(Nodes) end}}.

partition_test__(Nodes) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines)
                  end),

    OtherNodes = Nodes -- [a],
    add_voters(a, OtherNodes),

    ok = rpc_node(a,
                  fun () ->
                          {ok, _} = chronicle_kv:set(kv, a, 42),
                          {a, _} = chronicle_leader:get_leader(),
                          ok
                  end),

    [ok = vnet:disconnect(a, N) || N <- OtherNodes],

    Pid = rpc_node(a,
                   fun () ->
                           spawn(
                             fun () ->
                                     chronicle_kv:add(kv, b, 43)
                             end)
                   end),

    ok = rpc_node(b,
                  fun () ->
                          {ok, _} = chronicle_kv:add(kv, b, 44),
                          ok
                  end),

    chronicle_utils:terminate_and_wait(Pid, shutdown),

    [ok = vnet:connect(a, N) || N <- OtherNodes],

    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle_kv:sync(kv, 10000),
                          {ok, {42, _}} = chronicle_kv:get(kv, a),
                          {ok, {44, _}} = chronicle_kv:get(kv, b),
                          ok
                  end),

    ok.

%% MB-75350: the leader gets cut off from the other voters. The connections
%% go dead silently (no nodedown), as they do until net_kernel's tick timeout
%% expires. Once the old leader can't reach anyone, a new leader should be
%% elected quickly, whether the cuts happen together or one at a time.
simultaneous_leader_partition_test_() ->
    leader_partition_test_spec(0).

staggered_leader_partition_test_() ->
    leader_partition_test_spec(6000).

leader_partition_test_spec(CutInterval) ->
    Nodes = [a, b, c, d],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 60, fun () -> leader_partition_test__(Nodes, CutInterval) end}}.

leader_partition_test__(Nodes, CutInterval) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines)
                  end),
    add_voters(a, Nodes -- [a]),

    Leader = wait_for_leader(Nodes, [], deadline(10000)),
    Survivors = Nodes -- [Leader],

    [First | Rest] = Survivors,
    ok = chronicle_utils:blackhole(Leader, First),
    lists:foreach(
      fun (Survivor) ->
              timer:sleep(CutInterval),
              ok = chronicle_utils:blackhole(Leader, Survivor)
      end, Rest),

    Start = erlang:monotonic_time(millisecond),
    NewLeader = wait_for_leader(Survivors, [Leader], Start + 10000),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    ?debugFmt("Old leader: ~p, new leader: ~p, elected ~bms after last cut",
              [Leader, NewLeader, Elapsed]).

deadline(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

%% Waits until all Nodes agree on an established leader not in Excluded.
wait_for_leader(Nodes, Excluded, Deadline) ->
    Leaders = lists:usort(
                [rpc_node(N, fun chronicle_leader:get_leader/0)
                 || N <- Nodes]),
    case Leaders of
        [{Leader, _}] ->
            case lists:member(Leader, Excluded) of
                false ->
                    Leader;
                true ->
                    retry_wait_for_leader(Nodes, Excluded, Deadline, Leaders)
            end;
        _ ->
            retry_wait_for_leader(Nodes, Excluded, Deadline, Leaders)
    end.

retry_wait_for_leader(Nodes, Excluded, Deadline, Leaders) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        true ->
            timer:sleep(100),
            wait_for_leader(Nodes, Excluded, Deadline);
        false ->
            error({no_leader, Leaders})
    end.

proposer_crash_test_() ->
    Nodes = [a,b,c,d,e],
    {setup,
     fun () -> setup_vnet(Nodes) end,
     fun teardown_vnet/1,
     {timeout, 20, fun () ->
                           proposer_crash_test__(Nodes)
                   end}}.

proposer_crash_test__(Nodes) ->
    Machines = [{kv, chronicle_kv, []}],
    ok = rpc_node(a,
                  fun () ->
                          ok = chronicle:provision(Machines)
                  end),

    add_voters(a, Nodes -- [a]),

    NodeBody =
        fun (N) ->
                Pids = [spawn_link(
                          fun () ->
                                  timer:sleep(rand:uniform(500)),
                                  {ok, _} = chronicle_kv:set(kv, {N, I}, 2*I)
                          end) || I <- lists:seq(1, 2000)],

                lists:foreach(
                  fun (Pid) ->
                          ok = chronicle_utils:wait_for_process(
                                 Pid, 100000)
                  end, Pids)
        end,

    Pids = lists:map(
             fun (N) ->
                     spawn_link(
                       fun () ->
                               ok = rpc_node(
                                      N,
                                      fun () ->
                                              NodeBody(N)
                                      end)
                       end)
             end, Nodes),

    Crasher = spawn_link(
                fun R() ->
                        timer:sleep(rand:uniform(250)),
                        lists:foreach(
                          fun (N) ->
                                  Name = {N, chronicle_proposer},
                                  case vnet:whereis_name(Name) of
                                      undefined ->
                                          ok;
                                      Pid ->
                                          %% Make sure chronicle_proposer
                                          %% entered gen_statem
                                          %% loop. Otherwise we may kill it
                                          %% when chronicle_server is still
                                          %% waiting for
                                          %% chronicle_proposer:start_link()
                                          %% to return.
                                          _ = (catch sys:get_state(Pid)),
                                          exit(Pid, crash)
                                  end
                          end, Nodes),
                        R()
                end),

    lists:foreach(
      fun (Pid) ->
              ok = chronicle_utils:wait_for_process(Pid, 100000)
      end, Pids),

    chronicle_utils:terminate_linked_process(Crasher, shutdown).
