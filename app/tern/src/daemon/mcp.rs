//! The stdio endpoint for one plugin in one Tern pane. The client speaks
//! newline-delimited MCP on stdio. Only tool operations cross the existing
//! local daemon socket, as length-prefixed JSON. Neither the plugin id nor
//! the calling pane is taken from an MCP request.

use std::{
	io::{self, BufRead, Read as _, Write},
	path::Path,
	time::Duration,
};

use flume::Sender;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stencil_thread::{Builder, Qos};
use tern_plugins::{
	catalog::valid_id,
	host::mcp::{Reply, Request},
};

use super::{identity::PANE_SOCKET_ENV, script, transport, wire};

mod rpc;

#[cfg(test)]
mod tests;

/// Maximum number of outstanding requests from one process.
pub(super) const MAX_PENDING: usize = 16;
/// Largest request on stdin, including its delimiter.
const MAX_LINE: usize = 256 << 10;
/// Bound the daemon handshake and writes to an unresponsive daemon.
const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// The local script protocol's mcp operation. The enclosing id is unique
/// on this connection. Cancellation repeats the id of an outstanding call.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum Op {
	Request { plugin: String, block: u64, request: Request },
	Cancel,
}

impl Op {
	pub(super) fn decode(raw: &str) -> Option<Self> {
		// Apply a limit here too. A local script need not be our stdio client.
		if raw.len() > MAX_LINE + 1024 {
			return None;
		}
		let op = serde_json::from_str(raw).ok()?;
		if let Self::Request { plugin, .. } = &op
			&& !valid_id(plugin)
		{
			return None;
		}
		Some(op)
	}
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Response {
	pub(super) id:  u64,
	pub(super) mcp: Answer,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Answer {
	Ok(Reply),
	Error { kind: String, message: String },
}

impl Answer {
	pub(super) fn invalid(message: &str) -> Self {
		Self::Error { kind: "invalid".into(), message: message.into() }
	}

	pub(super) fn unavailable(message: &str) -> Self {
		Self::Error { kind: "unavailable".into(), message: message.into() }
	}
}

enum Event {
	Line(Vec<u8>),
	Oversize,
	Eof,
	Answer(Response),
}

/// A client may cancel or send another request while a tool is waiting
/// for a timer or a process. Keep both reads independent of writes.
pub(super) fn serve(plugin: &str) -> io::Result<()> {
	if !valid_id(plugin) {
		return Err(io::Error::other("Invalid plugin id"));
	}
	let socket = std::env::var_os(PANE_SOCKET_ENV).filter(|s| !s.is_empty());
	let Some((socket, block)) = socket
		.as_deref()
		.map(Path::new)
		.and_then(|path| script::pane_here(path).map(|id| (path, id)))
	else {
		return Err(io::Error::other("Run tern plugin mcp inside a Tern pane"));
	};
	let mut daemon = transport::connect(socket)?;
	daemon.set_read_timeout(Some(IO_TIMEOUT))?;
	daemon.set_write_timeout(Some(IO_TIMEOUT))?;
	wire::write_frame(&mut daemon, &wire::frame(br#"{"hello":{}}"#)?)?;
	let welcome: Value = serde_json::from_slice(&wire::read_frame(&mut daemon)?)?;
	if !welcome["welcome"]["ops"]
		.as_array()
		.is_some_and(|ops| ops.iter().any(|op| op == "mcp"))
	{
		return Err(io::Error::other("This Tern daemon does not support plugin MCP tools"));
	}
	daemon.set_read_timeout(None)?;
	let mut reader = daemon.try_clone()?;
	let (events, rx) = flume::bounded(4);
	let input = events.clone();
	Builder::new("mcp-stdin", Qos::User).spawn(move || {
		let mut stdin = io::stdin().lock();
		pump(&input, || line(&mut stdin));
	})?;
	Builder::new("mcp-replies", Qos::User).spawn(move || {
		pump(&events, || {
			let bytes = wire::read_frame(&mut reader)?;
			Ok(Event::Answer(serde_json::from_slice(&bytes)?))
		});
	})?;
	let mut server = rpc::Server::new(plugin, block);
	let mut stdout = io::stdout().lock();
	let mut eof = false;
	loop {
		let event = if let Some(deadline) = server.deadline() {
			rx.recv_deadline(deadline)
				.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "No MCP response from Tern"))??
		} else if eof {
			return Ok(());
		} else {
			rx.recv().map_err(io::Error::other)??
		};
		let action = match event {
			Event::Line(bytes) => server.input(&bytes),
			Event::Oversize => rpc::error(&Value::Null, -32600, "MCP request exceeds 256 KiB"),
			Event::Eof => {
				eof = true;
				continue;
			},
			Event::Answer(response) => server.answer(response),
		};
		match action {
			rpc::Action::None => {},
			rpc::Action::Print(response) => {
				serde_json::to_writer(&mut stdout, &response)?;
				stdout.write_all(b"\n")?;
				stdout.flush()?;
			},
			rpc::Action::Send(id, op) => {
				let request = serde_json::to_vec(&json!({"id": id, "mcp": op}))?;
				wire::write_frame(&mut daemon, &wire::frame(&request)?)?;
			},
		}
	}
}

fn pump(events: &Sender<io::Result<Event>>, mut read: impl FnMut() -> io::Result<Event>) {
	loop {
		let next = read();
		let end = matches!(next, Err(_) | Ok(Event::Eof));
		if events.send(next).is_err() || end {
			break;
		}
	}
}

/// Discard the rest of an oversized line without ever allocating it. The
/// next request starts after the newline, even if the first filled a pipe.
fn line(reader: &mut impl BufRead) -> io::Result<Event> {
	let mut bytes = Vec::new();
	match reader
		.take((MAX_LINE + 1) as u64)
		.read_until(b'\n', &mut bytes)?
	{
		0 => Ok(Event::Eof),
		n if n > MAX_LINE => {
			if !bytes.ends_with(b"\n") {
				reader.skip_until(b'\n')?;
			}
			Ok(Event::Oversize)
		},
		_ => Ok(Event::Line(bytes)),
	}
}
