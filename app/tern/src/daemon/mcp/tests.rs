use super::{
	rpc::{Action, Server},
	*,
};

fn printed(action: Action) -> Value {
	let Action::Print(value) = action else {
		panic!("expected a response, got {action:?}")
	};
	value
}

fn input(server: &mut Server<'_>, request: &Value) -> Action {
	server.input(&serde_json::to_vec(request).unwrap())
}

#[test]
fn stdio_recovers_after_bad_json_and_discards_a_whole_oversized_line() {
	let mut server = Server::new("notes", 7);
	let mut data = vec![b'x'; MAX_LINE + 20];
	data.extend_from_slice(b"oops\n{bad}\n{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"ping\"}\r\n");
	let mut reader = io::BufReader::with_capacity(17, &data[..]);
	assert!(matches!(line(&mut reader).unwrap(), Event::Oversize));
	let mut next = || {
		let Event::Line(bytes) = line(&mut reader).unwrap() else {
			panic!("expected a line")
		};
		printed(server.input(&bytes))
	};
	assert_eq!(next()["error"]["code"], -32700);
	assert_eq!(next(), json!({"jsonrpc":"2.0", "id":0, "result":{}}));
	assert!(matches!(line(&mut reader).unwrap(), Event::Eof));
}

#[test]
fn modern_requests_are_stateless_and_do_not_initialize_legacy_clients() {
	let mut server = Server::new("notes", 7);
	let meta = json!({
		"io.modelcontextprotocol/protocolVersion": "2026-07-28",
		"io.modelcontextprotocol/clientCapabilities": {}
	});
	let discover =
		json!({"jsonrpc":"2.0","id":3,"method":"server/discover","params":{"_meta":meta}});
	let answer = printed(input(&mut server, &discover));
	assert_eq!(answer["result"]["capabilities"]["tools"], json!({}));
	assert_eq!(answer["result"]["supportedVersions"], json!(["2026-07-28"]));
	assert_eq!(answer["result"]["resultType"], "complete");
	let list = json!({"jsonrpc":"2.0","id":0,"method":"tools/list"});
	assert_eq!(printed(input(&mut server, &list))["error"]["code"], -32002);
	let mut request = json!({
		"jsonrpc":"2.0", "id":"r", "method":"tools/call",
		"params":{"_meta":meta,"name":"read","plugin":"wrong","block":99}
	});
	let Action::Send(id, Op::Request { plugin, block, request: op }) = input(&mut server, &request)
	else {
		panic!("unrouted")
	};
	assert_eq!((plugin.as_str(), block), ("notes", 7));
	assert_eq!(op, Request::Call { name: "read".into(), arguments: json!({}) });
	let answer =
		printed(server.answer(Response { id, mcp: Answer::Ok(Reply::Value(json!([3, 4]))) }));
	assert_eq!(answer["id"], "r");
	assert_eq!(answer["result"]["structuredContent"], json!([3, 4]));
	request["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"] = Value::Null;
	assert_eq!(printed(input(&mut server, &request))["error"]["code"], -32602);
	request["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("unknown");
	let answer = printed(input(&mut server, &request));
	assert_eq!(answer["error"]["code"], -32022);
	assert_eq!(answer["error"]["data"]["requested"], "unknown");
}

#[test]
fn older_clients_receive_json_as_text_before_structured_content_was_introduced() {
	let mut server = Server::new("notes", 7);
	let init = json!({
		"jsonrpc":"2.0", "id":0, "method":"initialize",
		"params":{"protocolVersion":"2025-03-26"}
	});
	assert_eq!(printed(input(&mut server, &init))["result"]["protocolVersion"], "2025-03-26");
	let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read"}});
	let Action::Send(id, _) = input(&mut server, &call) else {
		panic!("missing request")
	};
	let value = json!({"note":"first"});
	let answer =
		printed(server.answer(Response { id, mcp: Answer::Ok(Reply::Value(value.clone())) }));
	let result = &answer["result"];
	assert!(result.get("structuredContent").is_none());
	let text = result["content"][0]["text"].as_str().unwrap();
	assert_eq!(serde_json::from_str::<Value>(text).unwrap(), value);
}

#[test]
fn cancelling_a_call_does_not_deliver_its_answer_to_a_reused_id() {
	let mut server = Server::new("notes", 7);
	let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}});
	let ack = printed(input(&mut server, &init));
	assert_eq!(ack["result"]["protocolVersion"], "2025-06-18");
	let call = json!({"jsonrpc":"2.0","id":"1","method":"tools/call","params":{"name":"echo"}});
	let Action::Send(old, _) = input(&mut server, &call) else {
		panic!("not called")
	};
	let mut cancel =
		json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}});
	assert!(matches!(input(&mut server, &cancel), Action::None));
	assert_eq!(printed(input(&mut server, &call))["error"]["code"], -32600);
	cancel["params"]["requestId"] = json!("1");
	assert!(matches!(input(&mut server, &cancel), Action::Send(id, Op::Cancel) if id == old));
	let Action::Send(new, _) = input(&mut server, &call) else {
		panic!("not called")
	};
	let response = |id, text| Response { id, mcp: Answer::Ok(Reply::Value(json!(text))) };
	assert!(matches!(server.answer(response(old, "old")), Action::None));
	let answer = printed(server.answer(response(new, "new")));
	assert_eq!(
		answer,
		json!({"jsonrpc":"2.0", "id":"1", "result":{"content":[{"type":"text","text":"new"}]}})
	);
}

#[test]
fn malformed_requests_do_not_dispatch_and_the_queue_is_bounded() {
	let mut server = Server::new("notes", 2);
	let init =
		json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"future"}});
	assert_eq!(printed(input(&mut server, &init))["result"]["protocolVersion"], "2025-11-25");
	for (method, params, code) in [
		("tools/list", json!({"cursor":"unknown"}), -32602),
		("resources/list", json!({}), -32601),
		("tools/call", json!({"name":"call", "arguments":[]}), -32602),
		("tools/call", json!({}), -32602),
	] {
		let request = json!({"jsonrpc":"2.0", "id":2, "method":method, "params":params});
		assert_eq!(printed(input(&mut server, &request))["error"]["code"], code);
	}
	let list = |id| json!({"jsonrpc":"2.0","id":id,"method":"tools/list"});
	for id in 0..MAX_PENDING {
		assert!(matches!(
			input(&mut server, &list(id)),
			Action::Send(_, Op::Request { request: Request::List, .. })
		));
	}
	assert_eq!(printed(input(&mut server, &list(MAX_PENDING)))["error"]["code"], -32000);
}
