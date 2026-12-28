// Scripted mock provider extension for hermetic compiled-omp E2E tests.

import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";

export default function mockProvider(pi: ExtensionAPI): void {
	const port = process.env.MOCK_PORT ?? "18765";
	const model = (id: string, input: string[]) => ({
		id,
		name: `Mock ${id}`,
		reasoning: false,
		input,
		cost: { input: 1, output: 2, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 64_000,
		maxTokens: 2_048,
	});
	pi.registerProvider("mock", {
		baseUrl: `http://127.0.0.1:${port}/v1`,
		apiKey: "mock-key",
		api: "openai-completions",
		models: [model("agent", ["text", "image"]), model("memory", ["text"])],
	} as unknown as Parameters<ExtensionAPI["registerProvider"]>[1]);
}
