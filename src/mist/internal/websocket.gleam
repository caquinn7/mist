import exception
import gleam/bit_array
import gleam/dynamic/decode
import gleam/erlang/atom
import gleam/erlang/process.{type Monitor, type Pid, type Selector, type Subject}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import glisten.{type Socket, type SocketReason}
import glisten/socket/options
import glisten/transport.{type Transport}
import gramps/websocket.{type Frame, CloseFrame, Control, PingFrame}
import gramps/websocket/compression.{type Compression, type Context}
import logging
import mist/internal/next.{type Next, AbnormalStop, Continue, NormalStop}

pub type ValidMessage(user_message) {
  SocketMessage(BitArray)
  SocketClosedMessage
  UserMessage(user_message)
}

pub type Handoff {
  HandoffReady
  HandoffAbort
}

pub type WebsocketMessage(user_message) {
  Valid(ValidMessage(user_message))
  Invalid
  Handoff(Handoff)
  HandoffCallerExited
}

pub type WebsocketConnection {
  WebsocketConnection(
    socket: Socket,
    transport: Transport,
    deflate: Option(Context),
  )
}

pub type HandlerMessage(user_message) {
  Internal(Frame)
  User(user_message)
}

pub type WebsocketState(state) {
  WebsocketState(
    buffer: BitArray,
    user: state,
    permessage_deflate: Option(Compression),
  )
}

type ActorState(state, user_message) {
  PendingHandoff(
    user: state,
    permessage_deflate: Option(Compression),
    caller_monitor: Monitor,
    active_selector: Selector(WebsocketMessage(user_message)),
    pending_messages: List(WebsocketMessage(user_message)),
  )
  Active(WebsocketState(state))
}

type StepResult(state, user_message) {
  StepContinue(
    state: WebsocketState(state),
    selector: Option(Selector(WebsocketMessage(user_message))),
  )
  StepNormalStop
  StepAbnormalStop(reason: String)
}

pub type Handler(state, message) =
  fn(state, HandlerMessage(message), WebsocketConnection) ->
    Next(state, message)

// TODO: this is pulled straight from glisten, prob should share it
fn message_selector() -> Selector(WebsocketMessage(user_message)) {
  process.new_selector()
  |> process.select_record(atom.create("tcp"), 2, fn(record) {
    {
      use data <- decode.field(2, decode.bit_array)
      decode.success(SocketMessage(data))
    }
    |> decode.run(record, _)
    |> result.replace_error(Nil)
    |> result.map(Valid)
    |> result.unwrap(Invalid)
  })
  |> process.select_record(atom.create("ssl"), 2, fn(record) {
    {
      use data <- decode.field(2, decode.bit_array)
      decode.success(SocketMessage(data))
    }
    |> decode.run(record, _)
    |> result.replace_error(Nil)
    |> result.map(Valid)
    |> result.unwrap(Invalid)
  })
  |> process.select_record(atom.create("ssl_closed"), 1, fn(_nil) {
    Valid(SocketClosedMessage)
  })
  |> process.select_record(atom.create("tcp_closed"), 1, fn(_nil) {
    Valid(SocketClosedMessage)
  })
}

pub fn initialize_connection(
  on_init: fn(WebsocketConnection) -> #(state, Option(Selector(user_message))),
  on_close: fn(state) -> Nil,
  handler: Handler(state, user_message),
  socket: Socket,
  transport: Transport,
  extensions: List(String),
  caller: Pid,
  handoff_reply: Subject(Subject(Handoff)),
) -> Result(actor.Started(Pid), actor.StartError) {
  let takeovers = websocket.get_context_takeovers(extensions)
  actor.new_with_initialiser(500, fn(subject) {
    let compression = case websocket.has_deflate(extensions) {
      True -> Some(compression.init(takeovers))
      False -> None
    }
    let connection =
      WebsocketConnection(
        socket:,
        transport:,
        deflate: option.map(compression, fn(compression) { compression.deflate }),
      )
    case exception.rescue(fn() { on_init(connection) }) {
      Ok(#(initial_state, user_selector)) -> {
        let caller_monitor = process.monitor(caller)
        let handoff_subject = process.new_subject()
        process.send(handoff_reply, handoff_subject)

        let active_selector = case user_selector {
          Some(user_selector) ->
            user_selector
            |> process.map_selector(UserMessage)
            |> process.map_selector(Valid)
            |> process.merge_selector(message_selector())
          None -> message_selector()
        }
        // Keep selecting user/socket messages while awaiting socket handoff so
        // gleam_otp's catch-all does not discard early messages (such as DOWN
        // notifications from on_init); buffer them until handoff completes.
        let pending_selector =
          active_selector
          |> process.select_map(handoff_subject, Handoff)
          |> process.select_specific_monitor(caller_monitor, fn(_) {
            HandoffCallerExited
          })

        PendingHandoff(
          user: initial_state,
          permessage_deflate: compression,
          caller_monitor:,
          active_selector:,
          pending_messages: [],
        )
        |> actor.initialised
        |> actor.selecting(pending_selector)
        |> actor.returning(subject)
        |> Ok
      }
      Error(err) -> {
        close_compression(compression)
        Error(string.inspect(err))
      }
    }
  })
  |> actor.on_message(fn(state, msg) {
    case state {
      PendingHandoff(
        user:,
        permessage_deflate:,
        caller_monitor:,
        active_selector:,
        pending_messages:,
      ) as pending ->
        case msg {
          Handoff(HandoffReady) -> {
            process.demonitor_process(caller_monitor)
            case set_active(transport, socket) {
              Ok(Nil) ->
                replay_pending_messages(
                  list.reverse(pending_messages),
                  WebsocketState(buffer: <<>>, user:, permessage_deflate:),
                  active_selector,
                  handler,
                  socket,
                  transport,
                  on_close,
                )
              Error(_) -> {
                close_compression(permessage_deflate)
                let _ = transport.close(transport, socket)
                on_close(user)
                actor.stop()
              }
            }
          }
          Handoff(HandoffAbort) | HandoffCallerExited -> {
            process.demonitor_process(caller_monitor)
            close_compression(permessage_deflate)
            on_close(user)
            actor.stop()
          }
          Valid(_) | Invalid ->
            actor.continue(
              PendingHandoff(..pending, pending_messages: [
                msg,
                ..pending_messages
              ]),
            )
        }
      Active(ws_state) ->
        case
          handle_active_message(
            ws_state,
            msg,
            handler,
            socket,
            transport,
            on_close,
          )
        {
          StepContinue(next_state, selector) -> {
            let next = actor.continue(Active(next_state))
            case selector {
              Some(selector) -> actor.with_selector(next, selector)
              None -> next
            }
          }
          StepNormalStop -> actor.stop()
          StepAbnormalStop(reason) -> actor.stop_abnormal(reason)
        }
    }
  })
  |> actor.start
  |> result.map(fn(started) { actor.Started(started.pid, started.pid) })
}

fn replay_pending_messages(
  messages: List(WebsocketMessage(user_message)),
  state: WebsocketState(state),
  selector: Selector(WebsocketMessage(user_message)),
  handler: Handler(state, user_message),
  socket: Socket,
  transport: Transport,
  on_close: fn(state) -> Nil,
) -> actor.Next(ActorState(state, user_message), WebsocketMessage(user_message)) {
  case messages {
    [] -> actor.continue(Active(state)) |> actor.with_selector(selector)
    [msg, ..rest] ->
      case
        handle_active_message(state, msg, handler, socket, transport, on_close)
      {
        StepContinue(next_state, next_selector) ->
          replay_pending_messages(
            rest,
            next_state,
            option.unwrap(next_selector, selector),
            handler,
            socket,
            transport,
            on_close,
          )
        StepNormalStop -> actor.stop()
        StepAbnormalStop(reason) -> actor.stop_abnormal(reason)
      }
  }
}

fn handle_active_message(
  state: WebsocketState(state),
  msg: WebsocketMessage(user_message),
  handler: Handler(state, user_message),
  socket: Socket,
  transport: Transport,
  on_close: fn(state) -> Nil,
) -> StepResult(state, user_message) {
  let connection =
    WebsocketConnection(
      socket:,
      transport:,
      deflate: option.map(state.permessage_deflate, fn(compression) {
        compression.deflate
      }),
    )
  case msg {
    Handoff(_) | HandoffCallerExited -> StepContinue(state, None)
    Valid(SocketMessage(data)) -> {
      let #(frames, rest) =
        websocket.decode_many_frames(
          <<state.buffer:bits, data:bits>>,
          option.map(state.permessage_deflate, fn(compression) {
            compression.inflate
          }),
          [],
        )
      frames
      |> websocket.aggregate_frames(None, [])
      |> result.map(fn(frames) {
        let next =
          apply_frames(
            frames,
            handler,
            connection,
            Continue(state.user, None),
            on_close,
          )
        case next {
          Continue(user_state, selector) ->
            StepContinue(
              WebsocketState(..state, buffer: rest, user: user_state),
              selector,
            )
          NormalStop -> {
            close_compression(state.permessage_deflate)
            StepNormalStop
          }
          AbnormalStop(reason) -> {
            close_compression(state.permessage_deflate)
            StepAbnormalStop(reason)
          }
        }
      })
      |> result.lazy_unwrap(fn() {
        logging.log(logging.Error, "Received a malformed WebSocket frame")
        on_close(state.user)
        close_compression(state.permessage_deflate)
        StepAbnormalStop("WebSocket received a malformed message")
      })
    }
    Valid(UserMessage(msg)) -> {
      exception.rescue(fn() { handler(state.user, User(msg), connection) })
      |> result.map(fn(cont) {
        case cont {
          Continue(user_state, selector) -> {
            let selector =
              selector
              |> map_user_selector
              |> option.map(fn(with_user) {
                process.merge_selector(message_selector(), with_user)
              })
            StepContinue(WebsocketState(..state, user: user_state), selector)
          }
          NormalStop -> {
            let _ =
              transport.send(
                connection.transport,
                connection.socket,
                websocket.encode_close_frame(websocket.Normal(<<>>), None),
              )
            close_compression(state.permessage_deflate)
            on_close(state.user)
            StepNormalStop
          }
          AbnormalStop(reason) -> {
            let _ =
              transport.send(
                connection.transport,
                connection.socket,
                websocket.encode_close_frame(
                  websocket.CustomCloseReason(
                    4000,
                    bit_array.from_string(reason),
                  ),
                  None,
                ),
              )
            close_compression(state.permessage_deflate)
            on_close(state.user)
            StepAbnormalStop(reason)
          }
        }
      })
      |> result.map_error(fn(_err) {
        logging.log(logging.Error, "Caught error in websocket handler")
      })
      |> result.lazy_unwrap(fn() {
        close_compression(state.permessage_deflate)
        on_close(state.user)
        StepAbnormalStop("Crash in user websocket handler")
      })
    }
    Valid(SocketClosedMessage) -> {
      close_compression(state.permessage_deflate)
      on_close(state.user)
      StepNormalStop
    }
    // TODO:  do we need to send something back for this?
    Invalid -> {
      logging.log(logging.Error, "Received a malformed WebSocket frame")
      close_compression(state.permessage_deflate)
      on_close(state.user)
      StepAbnormalStop("WebSocket received a malformed message")
    }
  }
}

fn close_compression(permessage_deflate: Option(Compression)) -> Nil {
  let _ =
    option.map(permessage_deflate, fn(contexts) {
      compression.close(contexts.deflate)
      compression.close(contexts.inflate)
    })
  Nil
}

fn apply_frames(
  frames: List(Frame),
  handler: Handler(state, user_message),
  connection: WebsocketConnection,
  next: Next(state, WebsocketMessage(user_message)),
  on_close: fn(state) -> Nil,
) -> Next(state, WebsocketMessage(user_message)) {
  case frames, next {
    _, AbnormalStop(reason) -> AbnormalStop(reason)
    _, NormalStop -> NormalStop
    [], next ->
      case set_active(connection.transport, connection.socket) {
        Ok(Nil) -> next
        Error(_) -> {
          case next {
            Continue(state, _) -> on_close(state)
            _ -> Nil
          }
          NormalStop
        }
      }
    [Control(CloseFrame(reason)), ..], Continue(state, _selector) -> {
      let _ =
        transport.send(
          connection.transport,
          connection.socket,
          websocket.encode_close_frame(reason, None),
        )
      on_close(state)
      NormalStop
    }
    [Control(PingFrame(payload)), ..rest],
      Continue(state, _selector) as continue
    -> {
      case
        transport.send(
          connection.transport,
          connection.socket,
          websocket.encode_pong_frame(payload, None),
        )
      {
        Ok(Nil) ->
          case set_active(connection.transport, connection.socket) {
            Ok(Nil) ->
              apply_frames(rest, handler, connection, continue, on_close)
            Error(_) -> {
              on_close(state)
              NormalStop
            }
          }
        Error(_) -> {
          on_close(state)
          AbnormalStop("Failed to send pong frame")
        }
      }
    }
    [frame, ..rest], Continue(state, prev_selector) -> {
      case
        exception.rescue(fn() { handler(state, Internal(frame), connection) })
      {
        Ok(Continue(state, selector)) -> {
          let next_selector =
            selector
            |> map_user_selector
            |> option.or(prev_selector)
            |> option.map(fn(with_user) {
              process.merge_selector(message_selector(), with_user)
            })

          apply_frames(
            rest,
            handler,
            connection,
            Continue(state, next_selector),
            on_close,
          )
        }
        Ok(AbnormalStop(reason)) -> {
          let _ =
            transport.send(
              connection.transport,
              connection.socket,
              websocket.encode_close_frame(
                websocket.CustomCloseReason(4000, bit_array.from_string(reason)),
                None,
              ),
            )
          on_close(state)
          AbnormalStop(reason)
        }
        Ok(NormalStop) -> {
          let _ =
            transport.send(
              connection.transport,
              connection.socket,
              websocket.encode_close_frame(websocket.Normal(<<>>), None),
            )
          on_close(state)
          NormalStop
        }
        Error(_reason) -> {
          logging.log(logging.Error, "Caught error in websocket handler")
          on_close(state)
          AbnormalStop("Crash in user websocket handler")
        }
      }
    }
  }
}

pub fn set_active(
  transport: Transport,
  socket: Socket,
) -> Result(Nil, SocketReason) {
  transport.set_opts(transport, socket, [options.ActiveMode(options.Once)])
}

fn map_user_selector(
  selector: Option(Selector(user_message)),
) -> Option(Selector(WebsocketMessage(user_message))) {
  option.map(
    selector,
    process.map_selector(_, fn(msg) { Valid(UserMessage(msg)) }),
  )
}
