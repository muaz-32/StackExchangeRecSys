import numpy as np
import pandas as pd
import torch
from torch.utils.data import Dataset
from typing import Dict, List

class UserQuestionPairs(Dataset):
    """
    Produces (user_id, pos_question_id, neg_question_id, user_tag_ids, q_pos_tag_ids, q_neg_tag_ids)
    for contrastive / BCE training later.
    """
    def __init__(
        self,
        users: pd.DataFrame,
        questions: pd.DataFrame,
        answers: pd.DataFrame,
        user_tag_map: Dict[int, List[int]],
        q_tag_map: Dict[int, List[int]],
        num_negatives: int = 1,
        max_tags: int = 16,
        seed: int = 42,
    ):
        self.users = users
        self.questions = questions
        self.answers = answers
        self.user_tag_map = user_tag_map
        self.q_tag_map = q_tag_map
        self.num_negatives = num_negatives
        self.max_tags = max_tags
        self.rng = np.random.default_rng(seed)

        # Build positives per user - using copy() instead of query
        self.user_pos = (
            answers.copy()  # Select all rows without filtering
            .groupby("user_id")["question_id"]
            .apply(list)
            .to_dict()
        )
        self.all_qids = questions["question_id"].tolist()
        self.user_ids = [u for u in users["user_id"].tolist() if u in self.user_pos]

    def __len__(self):
        return len(self.user_ids)

    def _pad(self, ids: List[int]) -> List[int]:
        # Padding/truncation handled in collate; here just truncate
        return ids[: self.max_tags]

    def __getitem__(self, idx):
        uid = self.user_ids[idx]
        pos_list = self.user_pos[uid]
        q_pos = self.rng.choice(pos_list)

        # sample negatives not in user positives
        neg = self.rng.choice([q for q in self.all_qids if q not in pos_list])

        u_tags = self._pad(self.user_tag_map.get(uid, []))
        qpos_tags = self._pad(self.q_tag_map.get(q_pos, []))
        qneg_tags = self._pad(self.q_tag_map.get(neg, []))

        return {
            "user_id": int(uid),
            "q_pos": int(q_pos),
            "q_neg": int(neg),
            "u_tags": torch.tensor(u_tags, dtype=torch.long),
            "qpos_tags": torch.tensor(qpos_tags, dtype=torch.long),
            "qneg_tags": torch.tensor(qneg_tags, dtype=torch.long),
        }
