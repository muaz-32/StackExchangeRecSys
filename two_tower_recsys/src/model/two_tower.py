import torch
import torch.nn as nn
import torch.nn.functional as F


class Tower(nn.Module):
    """
    Generic tower: takes sequences of tag IDs (batch, seq_len),
    embeds them, pools, then passes through an MLP.
    """

    def __init__(self, vocab_size, emb_dim=64, hidden_dim=128, num_layers=2, pad_id=0):
        super().__init__()
        self.embedding = nn.Embedding(vocab_size, emb_dim, padding_idx=pad_id)

        layers = []
        input_dim = emb_dim
        for _ in range(num_layers):
            layers.append(nn.Linear(input_dim, hidden_dim))
            layers.append(nn.ReLU())
            input_dim = hidden_dim
        self.mlp = nn.Sequential(*layers)

    def forward(self, tag_ids):
        """
        tag_ids: LongTensor (batch, seq_len)
        """
        # (batch, seq_len, emb_dim)
        emb = self.embedding(tag_ids)
        # mean pooling over non-pad tokens
        mask = (tag_ids != 0).unsqueeze(-1)  # (batch, seq_len, 1)
        summed = (emb * mask).sum(dim=1)
        counts = mask.sum(dim=1).clamp(min=1)
        pooled = summed / counts

        return self.mlp(pooled)


class TwoTower(nn.Module):
    def __init__(self, vocab_size, emb_dim=64, hidden_dim=128, pad_id=0):
        super().__init__()
        self.user_tower = Tower(vocab_size, emb_dim, hidden_dim, num_layers=2, pad_id=pad_id)
        self.question_tower = Tower(vocab_size, emb_dim, hidden_dim, num_layers=2, pad_id=pad_id)

    def encode_user(self, u_tags):
        return self.user_tower(u_tags)

    def encode_question(self, q_tags):
        return self.question_tower(q_tags)

    def forward(self, u_tags, q_tags):
        """
        u_tags: (batch, seq_len)
        q_tags: (batch, seq_len)
        returns: similarity score (batch,)
        """
        u_vec = self.user_tower(u_tags)  # (batch, hidden_dim)
        q_vec = self.question_tower(q_tags)  # (batch, hidden_dim)

        # dot product similarity
        sim = (u_vec * q_vec).sum(dim=1)
        return sim, u_vec, q_vec
