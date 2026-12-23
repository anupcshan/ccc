package pricing

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ModelPricing represents the pricing for a model in dollars per million tokens
type ModelPricing struct {
	Model        string  // Pricing key, e.g. "opus-5" or "deepseek-v4-pro-peak"
	Input        float64 // Base input tokens
	Cache5mWrite float64 // 5m cache writes
	Cache1hWrite float64 // 1h cache writes
	CacheRead    float64 // Cache hits & refreshes
	Output       float64 // Output tokens
}

// Pricing table for Claude model families (per million tokens)
var modelPricing = map[string]*ModelPricing{
	// Opus 5 is priced identically to Opus 4.8 ($5/$25). Fast mode is $10/$50.
	"opus-5": {
		Model:        "opus-5",
		Input:        5.00,
		Cache5mWrite: 6.25,
		Cache1hWrite: 10.00,
		CacheRead:    0.50,
		Output:       25.00,
	},
	"opus-5-fast": {
		Model:        "opus-5-fast",
		Input:        10.00,
		Cache5mWrite: 12.50,
		Cache1hWrite: 20.00,
		CacheRead:    1.00,
		Output:       50.00,
	},
	"opus-4.8": {
		Model:        "opus-4.8",
		Input:        5.00,
		Cache5mWrite: 6.25,
		Cache1hWrite: 10.00,
		CacheRead:    0.50,
		Output:       25.00,
	},
	"opus-4.8-fast": {
		Model:        "opus-4.8-fast",
		Input:        10.00,
		Cache5mWrite: 12.50,
		Cache1hWrite: 20.00,
		CacheRead:    1.00,
		Output:       50.00,
	},
	"opus-4.7": {
		Model:        "opus-4.7",
		Input:        5.00,
		Cache5mWrite: 6.25,
		Cache1hWrite: 10.00,
		CacheRead:    0.50,
		Output:       25.00,
	},
	"fable-5": {
		Model:        "fable-5",
		Input:        10.00,
		Cache5mWrite: 12.50,
		Cache1hWrite: 20.00,
		CacheRead:    1.00,
		Output:       50.00,
	},
	"opus-4.6": {
		Model:        "opus-4.6",
		Input:        5.00,
		Cache5mWrite: 6.25,
		Cache1hWrite: 10.00,
		CacheRead:    0.50,
		Output:       25.00,
	},
	"opus-4.6-longcontext": {
		Model:        "opus-4.6-longcontext",
		Input:        10.00,
		Cache5mWrite: 12.50,
		Cache1hWrite: 20.00,
		CacheRead:    1.00,
		Output:       37.50,
	},
	"opus-4.5": {
		Model:        "opus-4.5",
		Input:        5.00,
		Cache5mWrite: 6.25,
		Cache1hWrite: 10.00, // 2× input, following standard pattern
		CacheRead:    0.50,
		Output:       25.00,
	},
	"opus": {
		Model:        "opus",
		Input:        15.00,
		Cache5mWrite: 18.75,
		Cache1hWrite: 30.00,
		CacheRead:    1.50,
		Output:       75.00,
	},
	"sonnet": {
		Model:        "sonnet",
		Input:        3.00,
		Cache5mWrite: 3.75,
		Cache1hWrite: 6.00,
		CacheRead:    0.30,
		Output:       15.00,
	},
	"sonnet-longcontext": {
		Model:        "sonnet-longcontext",
		Input:        6.00,
		Cache5mWrite: 7.50,  // Proportionally scaled
		Cache1hWrite: 12.00, // Proportionally scaled
		CacheRead:    0.60,  // Proportionally scaled
		Output:       22.50,
	},
	// Sonnet 5 introductory pricing ($2/$10) runs through 2026-08-31.
	// Standard pricing ($3/$15) takes effect from 2026-09-01.
	// GetModelPricing selects between them by timestamp.
	"sonnet-5-intro": {
		Model:        "sonnet-5-intro",
		Input:        2.00,
		Cache5mWrite: 2.50,
		Cache1hWrite: 4.00,
		CacheRead:    0.20,
		Output:       10.00,
	},
	"sonnet-5": {
		Model:        "sonnet-5",
		Input:        3.00,
		Cache5mWrite: 3.75,
		Cache1hWrite: 6.00,
		CacheRead:    0.30,
		Output:       15.00,
	},
	"haiku-4.5": {
		Model:        "haiku-4.5",
		Input:        1.00,
		Cache5mWrite: 1.25,
		Cache1hWrite: 2.00,
		CacheRead:    0.10,
		Output:       5.00,
	},
	"haiku-3.5": {
		Model:        "haiku-3.5",
		Input:        0.80,
		Cache5mWrite: 1.00,
		Cache1hWrite: 1.60,
		CacheRead:    0.08,
		Output:       4.00,
	},
	"haiku-3": {
		Model:        "haiku-3",
		Input:        0.25,
		Cache5mWrite: 0.30,
		Cache1hWrite: 0.50,
		CacheRead:    0.03,
		Output:       1.25,
	},
	// DeepSeek V4 peak/off-peak rates took effect 2026-08-16 16:00 UTC.
	// Peak windows are weekdays 01:00-04:00 and 06:00-10:00 UTC.
	// Announced: https://api-docs.deepseek.com/news/news260813
	// Rates: https://api-docs.deepseek.com/quick_start/pricing/
	"deepseek-v4-pro-peak": {
		Model:        "deepseek-v4-pro-peak",
		Input:        1.32,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.044,
		Output:       3.96,
	},
	"deepseek-v4-pro-offpeak": {
		Model:        "deepseek-v4-pro-offpeak",
		Input:        0.66,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.022,
		Output:       1.98,
	},
	"deepseek-v4-flash-peak": {
		Model:        "deepseek-v4-flash-peak",
		Input:        0.44,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.014,
		Output:       1.32,
	},
	"deepseek-v4-flash-offpeak": {
		Model:        "deepseek-v4-flash-offpeak",
		Input:        0.22,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.007,
		Output:       0.66,
	},
	// DeepSeek V4.1-Flash pricing took effect 2026-09-10 04:00 UTC. The flash
	// model is billed at these rates whichever of its names a request uses.
	// Announced: https://api-docs.deepseek.com/news/news260910
	// Rates: https://api-docs.deepseek.com/quick_start/pricing/
	"deepseek-v4.1-flash-peak": {
		Model:        "deepseek-v4.1-flash-peak",
		Input:        0.30,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.006,
		Output:       1.20,
	},
	"deepseek-v4.1-flash-offpeak": {
		Model:        "deepseek-v4.1-flash-offpeak",
		Input:        0.15,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.003,
		Output:       0.60,
	},
	// Flat rates before the 2026-08-16 cutoff
	"deepseek-v4-pro": {
		Model:        "deepseek-v4-pro",
		Input:        0.435,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.003625,
		Output:       0.87,
	},
	"deepseek-v4-flash": {
		Model:        "deepseek-v4-flash",
		Input:        0.14,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0028,
		Output:       0.28,
	},
	// MiMo pricing: https://platform.xiaomimimo.com/docs/en-US/price/pay-as-you-go
	// UltraSpeed: https://mimo.mi.com/models/en-US/mimo-v2.5-pro-ultraspeed
	"mimo-v2.6-flash": {
		Model:        "mimo-v2.6-flash",
		Input:        0.14,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0028,
		Output:       0.28,
	},
	"mimo-v2.5-pro-ultraspeed": {
		Model:        "mimo-v2.5-pro-ultraspeed",
		Input:        1.305,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0108,
		Output:       2.61,
	},
	"mimo-v2.5-pro": {
		Model:        "mimo-v2.5-pro",
		Input:        0.435,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0036,
		Output:       0.87,
	},
	"mimo-v2.5": {
		Model:        "mimo-v2.5",
		Input:        0.14,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0028,
		Output:       0.28,
	},
	// GLM-5.3-Flash: https://docs.z.ai/guides/overview/pricing
	// A half-price promotion runs until 24:00 on 2026-09-09 Singapore time
	// (16:00 UTC). GetModelPricing selects between them by timestamp.
	"glm-5.3-flash": {
		Model:        "glm-5.3-flash",
		Input:        0.15,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.03,
		Output:       0.50,
	},
	"glm-5.3-flash-promo": {
		Model:        "glm-5.3-flash-promo",
		Input:        0.075,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.015,
		Output:       0.25,
	},
	// GLM pricing: https://docs.z.ai/guides/overview/pricing
	"glm-5.4": {
		Model:        "glm-5.4",
		Input:        1.4,
		Cache5mWrite: 0.0, // Cached Input Storage: limited-time free
		Cache1hWrite: 0.0,
		CacheRead:    0.26,
		Output:       4.4,
	},
	"glm-5.3": {
		Model:        "glm-5.3",
		Input:        1.4,
		Cache5mWrite: 0.0, // Cached Input Storage: limited-time free
		Cache1hWrite: 0.0,
		CacheRead:    0.26,
		Output:       4.4,
	},
	"glm-5.2": {
		Model:        "glm-5.2",
		Input:        1.4,
		Cache5mWrite: 0.0, // Cached Input Storage: limited-time free
		Cache1hWrite: 0.0,
		CacheRead:    0.26,
		Output:       4.4,
	},
	"glm-4.7": {
		Model:        "glm-4.7",
		Input:        0.6,
		Cache5mWrite: 0.0, // Cached Input Storage: limited-time free
		Cache1hWrite: 0.0,
		CacheRead:    0.11,
		Output:       2.2,
	},
	// OpenAI models from GPT-5.4 onward. Rates are per million tokens from
	// https://developers.openai.com/api/docs/pricing.
	// OpenAI publishes no cache write rate, so the write fields stay zero.
	// A -longcontext entry applies when a request's input exceeds 272K
	// tokens.
	"gpt-5.4": {
		Model:        "gpt-5.4",
		Input:        2.50,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.25,
		Output:       15.00,
	},
	"gpt-5.4-longcontext": {
		Model:        "gpt-5.4-longcontext",
		Input:        5.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.50,
		Output:       22.50,
	},
	"gpt-5.4-pro": {
		Model:        "gpt-5.4-pro",
		Input:        30.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0,
		Output:       180.00,
	},
	"gpt-5.4-pro-longcontext": {
		Model:        "gpt-5.4-pro-longcontext",
		Input:        60.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0,
		Output:       270.00,
	},
	"gpt-5.4-mini": {
		Model:        "gpt-5.4-mini",
		Input:        0.75,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.075,
		Output:       4.50,
	},
	"gpt-5.4-nano": {
		Model:        "gpt-5.4-nano",
		Input:        0.20,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.02,
		Output:       1.25,
	},
	"gpt-5.5": {
		Model:        "gpt-5.5",
		Input:        5.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.50,
		Output:       30.00,
	},
	"gpt-5.5-longcontext": {
		Model:        "gpt-5.5-longcontext",
		Input:        10.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    1.00,
		Output:       45.00,
	},
	"gpt-5.5-pro": {
		Model:        "gpt-5.5-pro",
		Input:        30.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0,
		Output:       180.00,
	},
	"gpt-5.5-pro-longcontext": {
		Model:        "gpt-5.5-pro-longcontext",
		Input:        60.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.0,
		Output:       270.00,
	},
	// GPT-5.6 Sol rates are promotional through 2026-11-30. The pricing page
	// does not publish the rates that follow.
	"gpt-5.6-sol": {
		Model:        "gpt-5.6-sol",
		Input:        4.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.40,
		Output:       20.00,
	},
	"gpt-5.6-sol-longcontext": {
		Model:        "gpt-5.6-sol-longcontext",
		Input:        8.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.80,
		Output:       30.00,
	},
	"gpt-5.6-terra": {
		Model:        "gpt-5.6-terra",
		Input:        2.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.20,
		Output:       12.00,
	},
	"gpt-5.6-terra-longcontext": {
		Model:        "gpt-5.6-terra-longcontext",
		Input:        4.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.40,
		Output:       18.00,
	},
	"gpt-5.6-luna": {
		Model:        "gpt-5.6-luna",
		Input:        0.20,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.02,
		Output:       1.20,
	},
	"gpt-5.6-luna-longcontext": {
		Model:        "gpt-5.6-luna-longcontext",
		Input:        0.40,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.04,
		Output:       1.80,
	},
	"gpt-6-astra": {
		Model:        "gpt-6-astra",
		Input:        10.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    1.00,
		Output:       50.00,
	},
	"gpt-6-astra-longcontext": {
		Model:        "gpt-6-astra-longcontext",
		Input:        20.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    2.00,
		Output:       75.00,
	},
	"gpt-6-sol": {
		Model:        "gpt-6-sol",
		Input:        2.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.20,
		Output:       10.00,
	},
	"gpt-6-sol-longcontext": {
		Model:        "gpt-6-sol-longcontext",
		Input:        4.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.40,
		Output:       15.00,
	},
	"gpt-6-luna": {
		Model:        "gpt-6-luna",
		Input:        0.10,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.01,
		Output:       0.50,
	},
	"gpt-6-luna-longcontext": {
		Model:        "gpt-6-luna-longcontext",
		Input:        0.20,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.02,
		Output:       0.75,
	},
	"gpt-6.1-sol": {
		Model:        "gpt-6.1-sol",
		Input:        2.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.10,
		Output:       10.00,
	},
	"gpt-6.1-sol-longcontext": {
		Model:        "gpt-6.1-sol-longcontext",
		Input:        4.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.20,
		Output:       15.00,
	},
	"gpt-6.1-terra": {
		Model:        "gpt-6.1-terra",
		Input:        1.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.05,
		Output:       5.00,
	},
	"gpt-6.1-terra-longcontext": {
		Model:        "gpt-6.1-terra-longcontext",
		Input:        2.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.10,
		Output:       7.50,
	},
	"gpt-6.2-astra": {
		Model:        "gpt-6.2-astra",
		Input:        8.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.40,
		Output:       40.00,
	},
	"gpt-6.2-astra-longcontext": {
		Model:        "gpt-6.2-astra-longcontext",
		Input:        16.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.80,
		Output:       60.00,
	},
	"gpt-6.2-sol": {
		Model:        "gpt-6.2-sol",
		Input:        2.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.10,
		Output:       10.00,
	},
	"gpt-6.2-sol-longcontext": {
		Model:        "gpt-6.2-sol-longcontext",
		Input:        4.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.20,
		Output:       15.00,
	},
	"gpt-6.3-astra": {
		Model:        "gpt-6.3-astra",
		Input:        8.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.40,
		Output:       40.00,
	},
	"gpt-6.3-astra-longcontext": {
		Model:        "gpt-6.3-astra-longcontext",
		Input:        16.00,
		Cache5mWrite: 0.0,
		Cache1hWrite: 0.0,
		CacheRead:    0.80,
		Output:       60.00,
	},
}

// isSonnet4 checks if the model is Sonnet 4 or 4.5
func isSonnet4(model string) bool {
	modelLower := strings.ToLower(model)
	if !strings.Contains(modelLower, "sonnet") {
		return false
	}
	// Sonnet 4 or 4.5 (not 3.x)
	return strings.Contains(modelLower, "sonnet-4") || strings.Contains(modelLower, "sonnet_4")
}

// claude46LongContextGADate is when 1M context became GA for Opus 4.6 and
// Sonnet 4.6 with no long-context premium. Before this date, >200K tokens
// incurred a surcharge for these models.
var claude46LongContextGADate = time.Date(2026, 3, 13, 0, 0, 0, 0, time.UTC)

// claudeSonnet5StandardDate is when Sonnet 5 introductory pricing ($2/$10)
// ends and standard pricing ($3/$15) begins.
var claudeSonnet5StandardDate = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

// deepSeekPeakPricingDate is when DeepSeek's V4 peak/off-peak pricing took
// effect. Requests before this used the flat rates.
var deepSeekPeakPricingDate = time.Date(2026, 8, 16, 16, 0, 0, 0, time.UTC)

// deepSeekV41FlashPricingDate is when DeepSeek's V4.1-Flash pricing took
// effect. Requests to the flash model before this used the V4-Flash rates.
var deepSeekV41FlashPricingDate = time.Date(2026, 9, 10, 4, 0, 0, 0, time.UTC)

// glmFlashPromoEndDate is when the GLM-5.3-Flash half-price promotion ends:
// 24:00 on 2026-09-09 Singapore time, which is 2026-09-09 16:00 UTC.
var glmFlashPromoEndDate = time.Date(2026, 9, 9, 16, 0, 0, 0, time.UTC)

// isDeepSeekPeakHour reports whether t falls in a DeepSeek peak pricing
// window. Peak windows are weekdays 01:00-04:00 and 06:00-10:00 UTC.
func isDeepSeekPeakHour(t time.Time) bool {
	t = t.UTC()
	if t.Weekday() == time.Saturday || t.Weekday() == time.Sunday {
		return false
	}
	h := t.Hour()
	return (h >= 1 && h < 4) || (h >= 6 && h < 10)
}

// gptLongContextThreshold is the input token count above which OpenAI models
// with a long-context tier use the -longcontext rates.
const gptLongContextThreshold = 272_000

// gptModelIDs lists the GPT models with pricing entries.
var gptModelIDs []string

func init() {
	for id := range modelPricing {
		if strings.HasPrefix(id, "gpt-") && !strings.HasSuffix(id, "-longcontext") {
			gptModelIDs = append(gptModelIDs, id)
		}
	}
}

// getGPTPricing returns pricing for a GPT model. The longest matching model
// ID wins, so dated snapshots still match and gpt-5.4-mini takes precedence
// over gpt-5.4.
func getGPTPricing(modelLower string, usage *UsageInfo) *ModelPricing {
	matched := ""
	for _, id := range gptModelIDs {
		if len(id) > len(matched) && strings.Contains(modelLower, id) {
			matched = id
		}
	}
	if matched == "" {
		return nil
	}
	if usage != nil {
		totalInputTokens := usage.InputTokens + usage.CacheCreationInputTokens + usage.CacheReadInputTokens
		if totalInputTokens > gptLongContextThreshold {
			if pricing, ok := modelPricing[matched+"-longcontext"]; ok {
				return pricing
			}
		}
	}
	return modelPricing[matched]
}

// GetModelPricing returns pricing for a model by detecting the family.
func GetModelPricing(model string, usage *UsageInfo, timestamp time.Time) *ModelPricing {
	modelLower := strings.ToLower(model)

	// Check for Fable
	if strings.Contains(modelLower, "fable") {
		return modelPricing["fable-5"]
	}

	// Check for Opus
	if strings.Contains(modelLower, "opus") {
		if strings.Contains(modelLower, "opus-5") || strings.Contains(modelLower, "opus_5") {
			if usage != nil && usage.Speed == "fast" {
				return modelPricing["opus-5-fast"]
			}
			return modelPricing["opus-5"]
		}
		if strings.Contains(modelLower, "4.8") || strings.Contains(modelLower, "4-8") {
			if usage != nil && usage.Speed == "fast" {
				return modelPricing["opus-4.8-fast"]
			}
			return modelPricing["opus-4.8"]
		}
		if strings.Contains(modelLower, "4.7") || strings.Contains(modelLower, "4-7") {
			return modelPricing["opus-4.7"]
		}
		if strings.Contains(modelLower, "4.6") || strings.Contains(modelLower, "4-6") {
			// Before 1M context GA, >200K tokens had a long-context surcharge
			if timestamp.Before(claude46LongContextGADate) && usage != nil {
				totalInputTokens := usage.InputTokens + usage.CacheCreationInputTokens + usage.CacheReadInputTokens
				if totalInputTokens > 200_000 {
					return modelPricing["opus-4.6-longcontext"]
				}
			}
			return modelPricing["opus-4.6"]
		}
		// Opus 4.5 has different pricing from older Opus models
		if strings.Contains(modelLower, "4.5") || strings.Contains(modelLower, "4-5") {
			return modelPricing["opus-4.5"]
		}
		return modelPricing["opus"]
	}

	// Check for Sonnet (all versions same price)
	if strings.Contains(modelLower, "sonnet") {
		// Sonnet 5 has time-dependent pricing. It is $2/$10 introductory
		// through 2026-08-31, then $3/$15 standard. Full 1M context at
		// standard pricing, so no long-context surcharge applies.
		if strings.Contains(modelLower, "sonnet-5") || strings.Contains(modelLower, "sonnet_5") {
			if timestamp.Before(claudeSonnet5StandardDate) {
				return modelPricing["sonnet-5-intro"]
			}
			return modelPricing["sonnet-5"]
		}
		// Sonnet 4/4.5/4.6 with > 200K input tokens get long-context pricing,
		// but Sonnet 4.6 is exempt after 1M context GA date
		if usage != nil && isSonnet4(model) {
			is46 := strings.Contains(modelLower, "4.6") || strings.Contains(modelLower, "4-6")
			if !is46 || timestamp.Before(claude46LongContextGADate) {
				totalInputTokens := usage.InputTokens + usage.CacheCreationInputTokens + usage.CacheReadInputTokens
				if totalInputTokens > 200_000 {
					return modelPricing["sonnet-longcontext"]
				}
			}
		}
		return modelPricing["sonnet"]
	}

	// Check for Haiku variants
	if strings.Contains(modelLower, "haiku") {
		// Check for specific versions
		if strings.Contains(modelLower, "4.5") || strings.Contains(modelLower, "4-5") {
			return modelPricing["haiku-4.5"]
		}
		if strings.Contains(modelLower, "3.5") || strings.Contains(modelLower, "3-5") {
			return modelPricing["haiku-3.5"]
		}
		// Default to Haiku 3 for older versions or unspecified
		return modelPricing["haiku-3"]
	}

	// Check for MiMo models. UltraSpeed and Pro both contain "mimo-v2.5-pro",
	// so UltraSpeed must be matched first.
	if strings.Contains(modelLower, "mimo-v2.6-flash") {
		return modelPricing["mimo-v2.6-flash"]
	}
	if strings.Contains(modelLower, "mimo-v2.5-pro-ultraspeed") {
		return modelPricing["mimo-v2.5-pro-ultraspeed"]
	}
	if strings.Contains(modelLower, "mimo-v2.5-pro") {
		return modelPricing["mimo-v2.5-pro"]
	}
	if strings.Contains(modelLower, "mimo-v2.5") {
		return modelPricing["mimo-v2.5"]
	}

	// Check for GLM (z.ai) models. Flash must be matched before glm-5.3,
	// which is a substring of every flash model name.
	if strings.Contains(modelLower, "glm-5.3-flash") {
		if timestamp.Before(glmFlashPromoEndDate) {
			return modelPricing["glm-5.3-flash-promo"]
		}
		return modelPricing["glm-5.3-flash"]
	}
	if strings.Contains(modelLower, "glm-5.4") {
		return modelPricing["glm-5.4"]
	}
	if strings.Contains(modelLower, "glm-5.3") {
		return modelPricing["glm-5.3"]
	}
	if strings.Contains(modelLower, "glm-5.2") {
		return modelPricing["glm-5.2"]
	}
	if strings.Contains(modelLower, "glm-4.7") {
		return modelPricing["glm-4.7"]
	}

	// Check for DeepSeek models. V4 pricing is time-dependent: flat rates
	// before 2026-08-16 16:00 UTC, then peak or off-peak by request time. The
	// flash model moved to V4.1-Flash rates on 2026-09-10 04:00 UTC.
	if strings.Contains(modelLower, "deepseek") {
		if strings.Contains(modelLower, "v4-pro") {
			if timestamp.Before(deepSeekPeakPricingDate) {
				return modelPricing["deepseek-v4-pro"]
			}
			if isDeepSeekPeakHour(timestamp) {
				return modelPricing["deepseek-v4-pro-peak"]
			}
			return modelPricing["deepseek-v4-pro-offpeak"]
		}
		// The flash model answers to deepseek-v4-flash (retired),
		// deepseek-v4-flash-vision-exp (retired) and deepseek-flash.
		if strings.Contains(modelLower, "v4-flash") || strings.Contains(modelLower, "deepseek-flash") {
			if timestamp.Before(deepSeekPeakPricingDate) {
				return modelPricing["deepseek-v4-flash"]
			}
			if timestamp.Before(deepSeekV41FlashPricingDate) {
				if isDeepSeekPeakHour(timestamp) {
					return modelPricing["deepseek-v4-flash-peak"]
				}
				return modelPricing["deepseek-v4-flash-offpeak"]
			}
			if isDeepSeekPeakHour(timestamp) {
				return modelPricing["deepseek-v4.1-flash-peak"]
			}
			return modelPricing["deepseek-v4.1-flash-offpeak"]
		}
		return nil
	}

	// Check for OpenAI GPT models.
	if strings.Contains(modelLower, "gpt-") {
		return getGPTPricing(modelLower, usage)
	}

	return nil
}

// CalculateCost calculates the cost in dollars for a message.
// timestamp is used to determine whether long-context pricing applies.
// Returns (cost, inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens, inputCost, outputCost, cacheReadCost, cacheWriteCost, pricingKey).
// pricingKey is empty if no valid pricing found.
func CalculateCost(msg *Message, timestamp time.Time) (float64, int, int, int, int, float64, float64, float64, float64, string) {
	if msg == nil || msg.Usage == nil || msg.Model == nil {
		return 0.0, 0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, ""
	}

	pricing := GetModelPricing(*msg.Model, msg.Usage, timestamp)
	if pricing == nil {
		usage := msg.Usage
		cacheWriteTokens := 0
		if usage.CacheCreation != nil {
			cacheWriteTokens = usage.CacheCreation.Ephemeral5mInputTokens + usage.CacheCreation.Ephemeral1hInputTokens
		}
		return 0.0, usage.InputTokens, usage.OutputTokens, usage.CacheReadInputTokens, cacheWriteTokens, 0.0, 0.0, 0.0, 0.0, *msg.Model
	}

	usage := msg.Usage

	// Base input tokens
	inputCost := float64(usage.InputTokens) / 1_000_000.0 * pricing.Input

	// Cache write tokens (5m and 1h separately)
	cacheWriteTokens := 0
	cacheWriteCost := 0.0
	if usage.CacheCreation != nil {
		cacheWriteTokens = usage.CacheCreation.Ephemeral5mInputTokens + usage.CacheCreation.Ephemeral1hInputTokens
		cacheWriteCost += float64(usage.CacheCreation.Ephemeral5mInputTokens) / 1_000_000.0 * pricing.Cache5mWrite
		cacheWriteCost += float64(usage.CacheCreation.Ephemeral1hInputTokens) / 1_000_000.0 * pricing.Cache1hWrite
	}

	// Cache read tokens
	cacheReadCost := float64(usage.CacheReadInputTokens) / 1_000_000.0 * pricing.CacheRead

	// Output tokens
	outputCost := float64(usage.OutputTokens) / 1_000_000.0 * pricing.Output

	totalCost := inputCost + cacheWriteCost + cacheReadCost + outputCost

	return totalCost, usage.InputTokens, usage.OutputTokens, usage.CacheReadInputTokens, cacheWriteTokens, inputCost, outputCost, cacheReadCost, cacheWriteCost, pricing.Model
}

// OpenRouter pricing types and caching

// OpenRouterModel represents a model from the OpenRouter API
type OpenRouterModel struct {
	ID      string            `json:"id"`
	Pricing OpenRouterPricing `json:"pricing"`
}

// OpenRouterPricing contains per-token pricing from OpenRouter (as strings, converted to float)
type OpenRouterPricing struct {
	Prompt          string `json:"prompt"`            // Cost per input token
	Completion      string `json:"completion"`        // Cost per output token
	InputCacheRead  string `json:"input_cache_read"`  // Cost per cache read token
	InputCacheWrite string `json:"input_cache_write"` // Cost per cache write token
}

// OpenRouterResponse is the API response structure
type OpenRouterResponse struct {
	Data []OpenRouterModel `json:"data"`
}

// OpenRouterCache holds the cached pricing data
type OpenRouterCache struct {
	FetchedAt time.Time                  `json:"fetched_at"`
	Models    map[string]OpenRouterModel `json:"models"` // keyed by model ID
}

var (
	openRouterCache     *OpenRouterCache
	openRouterCacheMu   sync.RWMutex
	openRouterCacheFile string
)

const openRouterCacheMaxAge = 24 * time.Hour

func init() {
	// Set up cache file path
	dataDir := os.Getenv("XDG_DATA_HOME")
	if dataDir == "" {
		homeDir, _ := os.UserHomeDir()
		dataDir = filepath.Join(homeDir, ".local", "share")
	}
	openRouterCacheFile = filepath.Join(dataDir, "ccc", "openrouter-pricing.json")
}

// loadOpenRouterCache loads the cached pricing from disk
func loadOpenRouterCache() (*OpenRouterCache, error) {
	openRouterCacheMu.RLock()
	if openRouterCache != nil {
		defer openRouterCacheMu.RUnlock()
		return openRouterCache, nil
	}
	openRouterCacheMu.RUnlock()

	openRouterCacheMu.Lock()
	defer openRouterCacheMu.Unlock()

	// Double-check after acquiring write lock
	if openRouterCache != nil {
		return openRouterCache, nil
	}

	// Try to load from disk
	data, err := os.ReadFile(openRouterCacheFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // No cache file yet
		}
		return nil, err
	}

	var cache OpenRouterCache
	if err := json.Unmarshal(data, &cache); err != nil {
		return nil, err
	}

	openRouterCache = &cache
	return openRouterCache, nil
}

// saveOpenRouterCache saves the pricing cache to disk
func saveOpenRouterCache(cache *OpenRouterCache) error {
	// Ensure directory exists
	dir := filepath.Dir(openRouterCacheFile)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	data, err := json.MarshalIndent(cache, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(openRouterCacheFile, data, 0644)
}

// fetchOpenRouterPricing fetches pricing from OpenRouter API
func fetchOpenRouterPricing() (*OpenRouterCache, error) {
	resp, err := http.Get("https://openrouter.ai/api/v1/models")
	if err != nil {
		return nil, fmt.Errorf("fetching OpenRouter models: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OpenRouter API returned status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading OpenRouter response: %w", err)
	}

	var apiResp OpenRouterResponse
	if err := json.Unmarshal(body, &apiResp); err != nil {
		return nil, fmt.Errorf("parsing OpenRouter response: %w", err)
	}

	cache := &OpenRouterCache{
		FetchedAt: time.Now(),
		Models:    make(map[string]OpenRouterModel),
	}

	for _, model := range apiResp.Data {
		cache.Models[model.ID] = model
	}

	return cache, nil
}

// ensureOpenRouterPricing ensures we have up-to-date OpenRouter pricing
func ensureOpenRouterPricing() *OpenRouterCache {
	cache, _ := loadOpenRouterCache()

	// Check if cache is fresh enough
	if cache != nil && time.Since(cache.FetchedAt) < openRouterCacheMaxAge {
		return cache
	}

	// Fetch fresh pricing
	newCache, err := fetchOpenRouterPricing()
	if err != nil {
		// If fetch fails but we have old cache, use it
		if cache != nil {
			return cache
		}
		return nil
	}

	// Save to disk and memory
	openRouterCacheMu.Lock()
	openRouterCache = newCache
	openRouterCacheMu.Unlock()

	if err := saveOpenRouterCache(newCache); err != nil {
		// Log but don't fail
		fmt.Fprintf(os.Stderr, "Warning: could not save OpenRouter cache: %v\n", err)
	}

	return newCache
}

// GetOpenRouterPricing looks up pricing for a model from OpenRouter.
func GetOpenRouterPricing(modelID string) *ModelPricing {
	cache := ensureOpenRouterPricing()
	if cache == nil {
		return nil
	}

	// Try exact match first
	model, ok := cache.Models[modelID]

	// Fallback: scan all models and match by the model name part (after last slash)
	if !ok {
		modelIDLower := strings.ToLower(modelID)
		for id, m := range cache.Models {
			// Extract the model name from "provider/model-name"
			parts := strings.Split(id, "/")
			if len(parts) >= 2 {
				modelName := strings.ToLower(parts[len(parts)-1])
				if modelName == modelIDLower {
					model = m
					ok = true
					break
				}
			}
		}
	}

	if !ok {
		return nil
	}

	// Convert per-token pricing to per-million-token pricing
	promptCost, _ := strconv.ParseFloat(model.Pricing.Prompt, 64)
	completionCost, _ := strconv.ParseFloat(model.Pricing.Completion, 64)
	cacheReadCost, _ := strconv.ParseFloat(model.Pricing.InputCacheRead, 64)
	cacheWriteCost, _ := strconv.ParseFloat(model.Pricing.InputCacheWrite, 64)

	return &ModelPricing{
		Model:        model.ID,
		Input:        promptCost * 1_000_000,
		Output:       completionCost * 1_000_000,
		CacheRead:    cacheReadCost * 1_000_000,
		Cache5mWrite: cacheWriteCost * 1_000_000, // OpenRouter doesn't distinguish 5m/1h
		Cache1hWrite: cacheWriteCost * 1_000_000,
	}
}

// CalculateCostWithDynamicPricing calculates cost using hardcoded pricing or OpenRouter fallback.
// timestamp is used to determine whether long-context pricing applies.
// Returns same values as CalculateCost, plus whether OpenRouter pricing was used
func CalculateCostWithDynamicPricing(model string, inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens int, timestamp time.Time) (float64, float64, float64, float64, float64, string, bool) {
	// First try hardcoded pricing
	usage := &UsageInfo{
		InputTokens:              inputTokens,
		CacheReadInputTokens:     cacheReadTokens,
		CacheCreationInputTokens: cacheWriteTokens,
	}
	pricing := GetModelPricing(model, usage, timestamp)
	usedOpenRouter := false

	if pricing == nil {
		// Fall back to OpenRouter
		pricing = GetOpenRouterPricing(model)
		if pricing != nil {
			usedOpenRouter = true
		}
	}

	if pricing == nil {
		// No pricing found - return zeros but with model name as key
		return 0.0, 0.0, 0.0, 0.0, 0.0, model, false
	}

	inputCost := float64(inputTokens) / 1_000_000.0 * pricing.Input
	outputCost := float64(outputTokens) / 1_000_000.0 * pricing.Output
	cacheReadCost := float64(cacheReadTokens) / 1_000_000.0 * pricing.CacheRead
	cacheWriteCost := float64(cacheWriteTokens) / 1_000_000.0 * pricing.Cache5mWrite // Use 5m rate as default

	totalCost := inputCost + outputCost + cacheReadCost + cacheWriteCost

	return totalCost, inputCost, outputCost, cacheReadCost, cacheWriteCost, pricing.Model, usedOpenRouter
}
