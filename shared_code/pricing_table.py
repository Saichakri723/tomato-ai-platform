"""INR pricing table and cost calculation helpers for Gemini and Groq models.

Prices are stored in INR per 1,000,000 tokens (USD->INR assumed ~85.0).
Used by the gateway budget estimator, async trace worker, and eval runner so
usage accounting stays 100% consistent across all services.
"""

from decimal import Decimal

# model_name -> (input_inr_per_1m_tokens, output_inr_per_1m_tokens)
MODEL_PRICING_INR_PER_1M: dict[str, tuple[float, float]] = {
    # Google Gemini
    "gemini-3.5-flash-lite": (25.50, 212.50),
    "gemini-3.8-flash": (63.75, 318.75),  # USD 0.75/3.75 until 2026-12-31, then doubles
    "gemini-2.5-flash": (12.75, 51.00),
    "gemini-2.5-flash-lite": (8.50, 34.00),
    "gemini-2.5-pro": (106.25, 425.00),
    "gemini-2.0-flash": (8.50, 34.00),
    "gemini-2.0-flash-lite": (6.38, 25.50),
    "gemini-1.5-flash": (6.38, 25.50),
    "gemini-1.5-pro": (106.25, 425.00),
    # Groq
    "openai/gpt-oss-20b": (6.38, 25.50),
    "openai/gpt-oss-120b": (12.75, 51.00),
    "qwen/qwen3.8-27b": (20.40, 34.00),
    "allam-2-7b": (4.25, 6.80),
    "llama-3.3-70b-versatile": (50.15, 67.15),
    "llama-3.1-8b-instant": (4.25, 6.80),
    "mixtral-8x7b-32768": (20.40, 20.40),
    "gemma2-9b-it": (17.00, 17.00),
}

DEFAULT_PRICING_INR_PER_1M: tuple[float, float] = (15.00, 45.00)


def get_model_pricing(model: str) -> tuple[float, float]:
    """Return (input_inr_per_1m, output_inr_per_1m) for a model name."""
    key = (model or "").strip().lower()
    if key in MODEL_PRICING_INR_PER_1M:
        return MODEL_PRICING_INR_PER_1M[key]
    for known, rates in MODEL_PRICING_INR_PER_1M.items():
        if known in key or key in known:
            return rates
    return DEFAULT_PRICING_INR_PER_1M


def calculate_cost_inr(model: str, prompt_tokens: int, completion_tokens: int) -> Decimal:
    """Compute exact INR cost from provider-reported token counts."""
    in_rate, out_rate = get_model_pricing(model)
    in_cost = (Decimal(max(0, prompt_tokens)) * Decimal(str(in_rate))) / Decimal("1000000")
    out_cost = (Decimal(max(0, completion_tokens)) * Decimal(str(out_rate))) / Decimal("1000000")
    return (in_cost + out_cost).quantize(Decimal("0.000001"))


def estimate_cost_inr(model: str, approx_input_tokens: int, max_output_tokens: int = 512) -> Decimal:
    """Conservative pre-flight cost estimate used before calling an upstream provider."""
    return calculate_cost_inr(model, approx_input_tokens, max_output_tokens)
