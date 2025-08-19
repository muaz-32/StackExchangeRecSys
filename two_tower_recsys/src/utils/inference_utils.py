import torch
from torch.utils.data import Dataset
from dotenv import load_dotenv
import os

load_dotenv()  # Loads variables from .env

PAD = os.getenv("PAD")
UNK = os.getenv("UNK")

class UserDataset(Dataset):
    def __init__(self, df, vocab, max_len=32):
        """
        df: DataFrame with columns ['user_id', 'tag']
        vocab: your tag vocabulary
        """
        self.df = df
        self.vocab = vocab
        self.max_len = max_len
        self.users = df["user_id"].unique()

    def __len__(self):
        return len(self.users)

    def __getitem__(self, idx):
        uid = self.users[idx]
        tags = self.df[self.df["user_id"] == uid]["tag"].tolist()
        ids = [self.vocab.stoi.get(t, self.vocab.stoi[UNK]) for t in tags]
        ids = ids[:self.max_len] + [self.vocab.stoi[PAD]] * (self.max_len - len(ids))
        return {
            "user_id": uid,
            "u_tags": torch.tensor(ids, dtype=torch.long)
        }

class QuestionDataset(Dataset):
    def __init__(self, df, vocab, max_len=32):
        """
        df: DataFrame with columns ['question_id', 'tag']
        """
        self.df = df
        self.vocab = vocab
        self.max_len = max_len
        self.questions = df["question_id"].unique()

    def __len__(self):
        return len(self.questions)

    def __getitem__(self, idx):
        qid = self.questions[idx]
        tags = self.df[self.df["question_id"] == qid]["tags"].iloc[0]
        tags = tags.split("|")
        ids = [self.vocab.stoi.get(t, self.vocab.stoi[UNK]) for t in tags]
        ids = ids[:self.max_len] + [self.vocab.stoi[PAD]] * (self.max_len - len(ids))
        return {
            "question_id": qid,
            "q_tags": torch.tensor(ids, dtype=torch.long)
        }

@torch.no_grad()
def encode_users(model, loader, device):
    user_ids, user_vecs = [], []
    for batch in loader:
        u_vec = model.encode_user(batch["u_tags"].to(device))
        user_vecs.append(u_vec.cpu())
        user_ids.extend(batch["user_id"])
    return torch.cat(user_vecs), user_ids

@torch.no_grad()
def encode_questions(model, loader, device):
    q_ids, q_vecs = [], []
    for batch in loader:
        q_vec = model.encode_question(batch["q_tags"].to(device))
        q_vecs.append(q_vec.cpu())
        q_ids.extend([int(qid) for qid in batch["question_id"].tolist()])
    return torch.cat(q_vecs), q_ids

def recommend(user_vec, question_vecs, question_ids, topk=5):
    sim = torch.matmul(user_vec.unsqueeze(0), question_vecs.T)
    topk_idx = sim.topk(topk).indices.squeeze().tolist()
    if isinstance(topk_idx, int):
        topk_idx = [topk_idx]
    return [question_ids[i] for i in topk_idx]
