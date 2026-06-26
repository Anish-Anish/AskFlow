---
base_model: unsloth/qwen2.5-14b-instruct-unsloth-bnb-4bit
library_name: peft
pipeline_tag: text-generation
tags:
- base_model:adapter:unsloth/qwen2.5-14b-instruct-unsloth-bnb-4bit
- lora
- sft
- transformers
- trl
- unsloth
---

# AskFlow pipeline model, first run (June 2026)

A LoRA adapter that turns an English question into pipeline YAML.

## Base model
Qwen2.5-14B-Instruct, loaded in 4-bit (`unsloth/qwen2.5-14b-instruct-unsloth-bnb-4bit`).

## Method
QLoRA (4-bit) with Unsloth. 68,812,800 trained parameters (0.46%). The adapter file is 275 MB.

## Data
1,035 question and pipeline pairs: 828 for training, 207 held out.

## Settings
| | |
|---|---|
| LoRA rank / alpha | 16 / 16 |
| Learning rate | 2e-4 |
| Batch | 1, accumulated over 4 steps |
| Saved at | 500 steps, about 2.4 epochs (3 epochs, 621 steps, were planned) |
| Hardware | AMD Instinct MI300X, ROCm |

## Result
**92%**: 46 of 50 held-out questions gave well-formed pipeline YAML, meaning the YAML loads and has
a pipeline in it. It is **not** exact match and **not** correctness.

## Limits
- Only the form of the output was measured, on 50 questions. A well-formed pipeline can still be wrong.
- This result belongs to this model only, not to any later one.
- Have a person review every pipeline before it runs.

## How to load it
The weights (`adapter_model.safetensors`) are not kept in git. Put the file in this folder, then,
from `training/`:

```python
from unsloth import FastLanguageModel
from safe_generate import safe_generate

model, tokenizer = FastLanguageModel.from_pretrained("./final_model", load_in_4bit=True)
question = "Alert me when inventory falls below 5 units in any warehouse"
prompt = f"### Instruction:\n{question}\n\n### Response:\n"
print(safe_generate(model, tokenizer, prompt, max_new_tokens=1024, temperature=0))
```

### Framework versions

- PEFT 0.19.1
