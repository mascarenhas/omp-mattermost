// Scripted OpenAI chat-completions server for the hermetic compiled-omp E2E suite.
// Captures every full wire request so scenarios can assert on active tools, incoming Mattermost
// aside deliveries, and zero credential leakage.

import { appendFileSync } from "node:fs";

export interface ToolCallSpec {
	name: string;
	args?: Record<string, unknown>;
}

export interface Reply {
	text?: string;
	tools?: ToolCallSpec[];
	delayMs?: number;
	status?: number;
}

export interface WireMessage {
	role: string;
	content?: unknown;
	tool_calls?: { id: string; function: { name: string; arguments: string } }[];
	tool_call_id?: string;
}

export interface WireRequest {
	n: number;
	model: string;
	system: string;
	messages: WireMessage[];
	tools: string[];
	last: string;
	transcript: string;
	body: Record<string, unknown>;
	rule: number;
}

export interface Rule {
	when?: (req: WireRequest) => boolean;
	times?: number;
	reply: Reply | ((req: WireRequest) => Reply);
}

export interface Script {
	rules: Rule[];
	default?: Reply | ((req: WireRequest) => Reply);
}

export function contentText(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	return content.map(part => (part && typeof part === "object" && "text" in part ? String(part.text) : "")).join("");
}

function renderMessage(message: WireMessage): string {
	const calls = message.tool_calls?.map(call => `${call.function.name}(${call.function.arguments})`).join(" ") ?? "";
	return `${message.role}: ${contentText(message.content)}${calls ? ` ${calls}` : ""}`;
}

export function tool(name: string, args: Record<string, unknown> = {}): ToolCallSpec {
	return { name, args };
}

export class MockLlm {
	readonly log: WireRequest[] = [];
	#script: Script = { rules: [] };
	#fired = new Map<number, number>();
	#server: Bun.Server<undefined> | undefined;
	readonly #logFile: string | undefined;

	constructor(logFile?: string) {
		this.#logFile = logFile;
	}

	setScript(script: Script): void {
		this.#script = script;
		this.#fired.clear();
	}

	get port(): number {
		return this.#server?.port ?? 0;
	}

	start(): number {
		this.#server = Bun.serve({ hostname: "127.0.0.1", port: 0, idleTimeout: 0, fetch: req => this.#handle(req) });
		return this.port;
	}

	stop(): void {
		this.#server?.stop(true);
	}

	#pick(req: WireRequest): { reply: Reply; rule: number } {
		const resolve = (reply: Reply | ((req: WireRequest) => Reply)): Reply =>
			typeof reply === "function" ? reply(req) : reply;
		for (const [index, rule] of this.#script.rules.entries()) {
			const used = this.#fired.get(index) ?? 0;
			if (rule.times !== undefined && used >= rule.times) continue;
			if (rule.when && !rule.when(req)) continue;
			this.#fired.set(index, used + 1);
			return { reply: resolve(rule.reply), rule: index };
		}
		return { reply: this.#script.default ? resolve(this.#script.default) : { text: "OK" }, rule: -1 };
	}

	async #handle(request: Request): Promise<Response> {
		const url = new URL(request.url);
		if (request.method !== "POST" || !url.pathname.endsWith("/chat/completions")) {
			return new Response("{}", { status: 404 });
		}
		const body = (await request.json()) as Record<string, unknown> & {
			model: string;
			messages?: WireMessage[];
			tools?: { function?: { name?: string } }[];
			stream?: boolean;
		};
		const all = body.messages ?? [];
		const isSystem = (m: WireMessage): boolean => m.role === "system" || m.role === "developer";
		const messages = all.filter(m => !isSystem(m));
		const req: WireRequest = {
			n: this.log.length + 1,
			model: body.model,
			system: all.filter(isSystem).map(m => contentText(m.content)).join("\n\n"),
			messages,
			tools: (body.tools ?? []).map(t => t.function?.name ?? "").filter(Boolean),
			last: messages.length ? renderMessage(messages[messages.length - 1]!) : "",
			transcript: messages.map(renderMessage).join("\n"),
			body,
			rule: -1,
		};
		const isAux = req.tools.length === 0 && messages.length <= 2 && /\b(title|predict)/i.test(req.system);
		const picked = isAux ? { reply: { text: "ok" } as Reply, rule: -2 } : this.#pick(req);
		req.rule = picked.rule;
		const reply = picked.reply;
		this.log.push(req);
		if (this.#logFile) appendFileSync(this.#logFile, `${JSON.stringify(req)}\n`);

		if (reply.status) {
			return Response.json(
				{ error: { message: reply.text ?? "mock failure", type: "invalid_request_error" } },
				{ status: reply.status },
			);
		}

		const id = `chatcmpl-${req.n}`;
		const usage = { prompt_tokens: 100, completion_tokens: 20, total_tokens: 120 };
		const toolCalls = (reply.tools ?? []).map((call, index) => ({
			index,
			id: `call_${req.n}_${index}`,
			type: "function",
			function: { name: call.name, arguments: JSON.stringify(call.args ?? {}) },
		}));
		const finish = toolCalls.length ? "tool_calls" : "stop";

		if (body.stream === false) {
			if (reply.delayMs) await Bun.sleep(reply.delayMs);
			return Response.json({
				id,
				object: "chat.completion",
				created: 1,
				model: body.model,
				choices: [
					{
						index: 0,
						finish_reason: finish,
						message: {
							role: "assistant",
							content: reply.text ?? "",
							...(toolCalls.length ? { tool_calls: toolCalls.map(({ index: _index, ...call }) => call) } : {}),
						},
					},
				],
				usage,
			});
		}

		const encoder = new TextEncoder();
		const frame = (payload: Record<string, unknown>): Uint8Array =>
			encoder.encode(`data: ${JSON.stringify({ id, object: "chat.completion.chunk", created: 1, model: body.model, ...payload })}\n\n`);
		const delta = (d: Record<string, unknown>, finishReason: string | null = null): Uint8Array =>
			frame({ choices: [{ index: 0, delta: d, finish_reason: finishReason }] });

		const stream = new ReadableStream({
			async start(controller) {
				controller.enqueue(delta({ role: "assistant", content: "" }));
				if (reply.delayMs) await Bun.sleep(reply.delayMs);
				if (reply.text) controller.enqueue(delta({ content: reply.text }));
				for (const call of toolCalls) controller.enqueue(delta({ tool_calls: [call] }));
				controller.enqueue(delta({}, finish));
				controller.enqueue(frame({ choices: [], usage }));
				controller.enqueue(encoder.encode("data: [DONE]\n\n"));
				controller.close();
			},
		});
		return new Response(stream, { headers: { "content-type": "text/event-stream" } });
	}
}
