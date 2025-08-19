from collections import Counter
from dataclasses import dataclass
from typing import Dict, Iterable, List
from dotenv import load_dotenv
import os

load_dotenv()  # Loads variables from .env

PAD = os.getenv("PAD")
UNK = os.getenv("UNK")

@dataclass
class TagVocab:
    stoi: Dict[str, int]
    itos: List[str]

    @classmethod
    def build(cls, tag_iter: Iterable[str], min_freq: int = 1):
        counter = Counter(tag_iter)
        tokens = [PAD, UNK] + [t for t, c in counter.items() if c >= min_freq]
        stoi = {t: i for i, t in enumerate(tokens)}
        return cls(stoi=stoi, itos=tokens)

    def encode(self, tags: List[str]) -> List[int]:
        unk = self.stoi[UNK]
        return [self.stoi.get(t, unk) for t in tags]

    def __len__(self):
        return len(self.itos)
