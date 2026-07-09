/**
 * DeepInfra Custom Provider Extension for pi
 * ==========================================
 *
 * Registers DeepInfra (api.deepinfra.com) as a custom provider in pi.
 * DeepInfra exposes an OpenAI-compatible chat completions API, so we use
 * the "openai-completions" API adapter.
 *
 * Usage:
 *   pi --extension extensions/deepinfra-provider.js \
 *      --provider deepinfra \
 *      --model deepseek-ai/DeepSeek-V3.1 \
 *      --api-key $DEEPINFRA_TOKEN \
 *      --print "your prompt"
 *
 * Or install permanently:
 *   pi install extensions/deepinfra-provider.js
 *
 * Models defined here mirror the Ch10 experiment model pool.
 */
export default function (pi) {
  pi.registerProvider("deepinfra", {
    name: "DeepInfra",
    baseUrl: process.env.DEEPINFRA_BASE_URL || "https://api.deepinfra.com/v1/openai",
    apiKey: process.env.DEEPINFRA_TOKEN || "$DEEPINFRA_TOKEN",
    api: "openai-completions",

    // DeepInfra uses standard OpenAI-compatible chat completions.
    // Some models support reasoning_effort; others don't.
    // We set compat to handle both cases gracefully.
    compat: {
      supportsDeveloperRole: true,
      supportsReasoningEffort: true,
    },

    models: [
      // ── Primary repair model (strongest Ch10 performer) ──
      {
        id: "deepseek-ai/DeepSeek-V3.1",
        name: "DeepSeek V3.1",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 16384,
      },
      // ── Medium-tier model (MoE, 35B active) ──
      {
        id: "Qwen/Qwen3.6-35B-A3B",
        name: "Qwen 3.6 35B (A3B MoE)",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 16384,
      },
      // ── Efficiency model (smaller, faster) ──
      {
        id: "google/gemma-4-26B-A4B-it",
        name: "Gemma 4 26B (A4B)",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 8192,
      },
      // ── Additional models available for exploratory runs ──
      {
        id: "deepseek-ai/DeepSeek-V4-Flash",
        name: "DeepSeek V4 Flash",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 16384,
      },
      {
        id: "Qwen/Qwen3-Max-Thinking",
        name: "Qwen3 Max (Thinking)",
        reasoning: true,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 16384,
      },
      {
        id: "zai-org/GLM-5",
        name: "GLM-5",
        reasoning: false,
        input: ["text"],
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 128000,
        maxTokens: 16384,
      },
    ],
  });
}
