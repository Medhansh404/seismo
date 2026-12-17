# Seismo Agent-Nativeness Evaluation Report

- **Generated At**: `2026-12-17T04:44:40Z`
- **Mode**: `offline`
- **Scenarios**: 5 (75 total runs)

## Ablation Matrix Summary

| Tool Config | Agent Profile | Accuracy | Avg Tokens | Token Savings | Avg Turns | Schema Tok | ANS (0-100) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `raw_backend_mcp` | `legacy_small` | 20.0% | 15878 | 1.0x | 3.4 | 2748 | 23.4 |
| `raw_backend_mcp` | `mid_tier` | 100.0% | 15878 | 1.0x | 3.4 | 2748 | 67.4 |
| `raw_backend_mcp` | `frontier` | 100.0% | 15878 | 1.0x | 3.4 | 2748 | 67.4 |
| `seismo_triage_only` | `legacy_small` | 78.7% | 121 | 131.2x | 1.0 | 95 | 88.1 |
| `seismo_triage_only` | `mid_tier` | 78.7% | 121 | 131.2x | 1.0 | 95 | 88.1 |
| `seismo_triage_only` | `frontier` | 78.7% | 121 | 131.2x | 1.0 | 95 | 88.1 |
| `seismo_no_bookmarks` | `legacy_small` | 100.0% | 2354 | 6.8x | 5.4 | 896 | 92.0 |
| `seismo_no_bookmarks` | `mid_tier` | 100.0% | 2354 | 6.8x | 5.4 | 896 | 92.0 |
| `seismo_no_bookmarks` | `frontier` | 100.0% | 2354 | 6.8x | 5.4 | 896 | 92.0 |
| `seismo_full_redacted` | `legacy_small` | 100.0% | 665 | 23.9x | 4.0 | 896 | 96.5 |
| `seismo_full_redacted` | `mid_tier` | 100.0% | 665 | 23.9x | 4.0 | 896 | 96.5 |
| `seismo_full_redacted` | `frontier` | 100.0% | 665 | 23.9x | 4.0 | 896 | 96.5 |
| `seismo_full_unredacted` | `legacy_small` | 100.0% | 666 | 23.9x | 4.0 | 896 | 96.5 |
| `seismo_full_unredacted` | `mid_tier` | 100.0% | 666 | 23.9x | 4.0 | 896 | 96.5 |
| `seismo_full_unredacted` | `frontier` | 100.0% | 666 | 23.9x | 4.0 | 896 | 96.5 |

## Per-Scenario Breakdown

| Scenario | Category | Raw MCP Tokens/Acc | Seismo Full Tokens/Acc | Savings |
| --- | --- | ---: | ---: | ---: |
| `cache_busting_prompt` | `cache_efficiency` | 9343 / 100% | 501 / 100% | 94.6% |
| `deep_tool_loop` | `loop_detection` | 19432 / 67% | 295 / 100% | 98.5% |
| `multiday_idle_spike` | `long_horizon` | 21802 / 67% | 341 / 100% | 98.4% |
| `p95_latency_outlier` | `latency_outlier` | 16279 / 67% | 338 / 100% | 97.9% |
| `silent_tool_failure` | `silent_failure` | 12535 / 67% | 1851 / 100% | 85.2% |

## Key Ablation Findings

- **Redacted vs. Unredacted Accuracy Parity**: `seismo_full_redacted` achieved 100.0% accuracy vs. 100.0% for `seismo_full_unredacted` (delta +0.0 pp), confirming default-on redaction preserves diagnostic fidelity.
- **Legacy-Model Accuracy Lift**: `legacy_small` improved from 20.0% (`raw_backend_mcp`) to 100.0% (`seismo_full_redacted`, +80.0 pp) while reducing average tokens from 15878 to 665.
- **Bookmark Savings**: Enabling Zoom 0 anomaly bookmarks reduced average tokens from 2354 to 665 (71.7% savings) and turns from 5.4 to 4.0.
- **Schema Budget Compliance (PASS)**: Max `seismo` schema overhead is 896 tokens (budget `< 1,000` tokens) vs. 2748 tokens for `raw_backend_mcp`.
