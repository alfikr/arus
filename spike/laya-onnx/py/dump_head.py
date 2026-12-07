"""Write what a Java runtime needs besides the graph: the precomputed question head, and tokenizer cases.

The head ([CLS] <type> instructions [SEP] [MASK] opt0 ... [SEP]) depends only on the question, so it is
computed once at pipeline compile time. Per record the runtime only serializes the state, tokenizes it
and appends it. out/head.json holds the head; out/tokenizer_cases.json holds states with the ids
Python produces for them, including strings where a JSON or tokenizer port usually disagrees.
"""
import json
import os

from spike_setup import CHECKPOINT, LONG_SAMPLES, OUT, QUESTIONS, SAMPLES, state

from transformers import AutoTokenizer
from laya.agent import Agent
from laya.common import build_head, build_sequence, encode_text, serialize_state

tok = AutoTokenizer.from_pretrained(os.path.join(CHECKPOINT, "tokenizer"))
cfg = json.load(open(os.path.join(CHECKPOINT, "rl_agent_config.json")))
q = Agent._to_internal(QUESTIONS["context"])
head_ids, markers, stats = build_head(tok, q, cfg["head_max_len"])
json.dump({"head_ids": head_ids, "markers": markers, "max_len": cfg["max_len"], "sep_id": tok.sep_token_id,
           "pad_id": tok.pad_token_id, "mask_token": tok.mask_token, "qtype": 0,
           "labels": list(QUESTIONS["context"]["criteria"]), "options": stats},
          open(os.path.join(OUT, "head.json"), "w"))

tricky = [
    'kutip "ganda" dan \\ backslash',
    "baris satu\nbaris dua\tdengan tab",
    "emoji 🙏🏽 dan aksen café, naïve, Ünïcödé",
    "karakter kontrol \u0001 dan \u001f, juga   pemisah baris",
    "teks berisi <mask> token yang harus diganti spasi",
    "  spasi   berlebih  di  awal dan akhir  ",
    "中文 العربية हिन्दी ภาษาไทย 한국어",
    "",
]
cases = []
for text in [t for t, _ in SAMPLES + LONG_SAMPLES] + tricky:
    s = state(text)
    serialized = serialize_state(s)
    ids = encode_text(tok, serialized.replace(tok.mask_token, " "), add_special_tokens=False)["input_ids"]
    seq, _ = build_sequence(tok, s, q, cfg["max_len"], cfg["head_max_len"])
    cases.append({"text": text, "serialized": serialized, "state_ids": ids, "sequence": seq})
json.dump(cases, open(os.path.join(OUT, "tokenizer_cases.json"), "w"), ensure_ascii=False)
print(f"head {len(head_ids)} tokens, {len(markers)} options at {markers}; {len(cases)} tokenizer cases")
