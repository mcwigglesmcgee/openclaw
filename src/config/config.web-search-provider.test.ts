import { describe, expect, it } from "vitest";
import { validateConfigObject } from "./config.js";

describe("web search provider config", () => {
  it("accepts perplexity provider and config", () => {
    const res = validateConfigObject({
      tools: {
        web: {
          search: {
            enabled: true,
            provider: "perplexity",
            perplexity: {
              apiKey: "test-key",
              baseUrl: "https://api.perplexity.ai",
              model: "perplexity/sonar-pro",
            },
          },
        },
      },
    });

    expect(res.ok).toBe(true);
  });

  it("accepts grok provider and config", () => {
    const res = validateConfigObject({
      tools: {
        web: {
          search: {
            enabled: true,
            provider: "grok",
            grok: {
              apiKey: "xai-test-key",
              model: "grok-4-1-fast",
              inlineCitations: true,
            },
          },
        },
      },
    });

    expect(res.ok).toBe(true);
  });

  it("accepts octen provider and config", () => {
    const res = validateConfigObject({
      tools: {
        web: {
          search: {
            enabled: true,
            provider: "octen",
            octen: {
              apiKey: "octen-test-key",
              baseUrl: "https://api.octen.ai",
            },
          },
        },
      },
    });

    expect(res.ok).toBe(true);
  });
});
