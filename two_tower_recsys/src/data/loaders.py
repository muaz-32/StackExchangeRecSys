from typing import Dict, List
import torch
from torch.utils.data import DataLoader

def _pad_batch(seqs: List[torch.Tensor], pad_id: int) -> torch.Tensor:
    maxlen = max(s.size(0) for s in seqs) if seqs else 1
    out = torch.full((len(seqs), maxlen), pad_id, dtype=torch.long)
    for i, s in enumerate(seqs):
        out[i, : s.size(0)] = s
    return out

def make_collate(pad_id: int):
    def collate(batch: List[Dict]):
        u_tags = _pad_batch([b["u_tags"] for b in batch], pad_id)
        qpos_tags = _pad_batch([b["qpos_tags"] for b in batch], pad_id)
        qneg_tags = _pad_batch([b["qneg_tags"] for b in batch], pad_id)

        return {
            "user_id": torch.tensor([b["user_id"] for b in batch], dtype=torch.long),
            "q_pos": torch.tensor([b["q_pos"] for b in batch], dtype=torch.long),
            "q_neg": torch.tensor([b["q_neg"] for b in batch], dtype=torch.long),
            "u_tags": u_tags,
            "qpos_tags": qpos_tags,
            "qneg_tags": qneg_tags,
        }
    return collate

def make_loader(dataset, batch_size: int, num_workers: int, pad_id: int, shuffle: bool = True):
    return DataLoader(
        dataset,
        batch_size=batch_size,
        shuffle=shuffle,
        num_workers=num_workers,
        pin_memory=True,
        collate_fn=make_collate(pad_id),
    )
