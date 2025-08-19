import torch
from torch.utils.data import DataLoader
import pandas as pd
from src.model.two_tower import TwoTower
from prepare_data import build_tag_vocab
from src.data.vocab import PAD
from dotenv import load_dotenv
import os

load_dotenv()  # Loads variables from .env
topk = int(os.getenv("topk", "5"))  # Default to 5 if not set

# Import our datasets and functions
from src.utils.inference_utils import UserDataset, QuestionDataset, encode_users, encode_questions, recommend

def main():
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    # --- load vocabulary ---
    vocab = build_tag_vocab()

    # --- initialize model ---
    model = TwoTower(
        vocab_size=len(vocab),
        emb_dim=64,
        hidden_dim=128,
        pad_id=vocab.stoi[PAD],
    ).to(device)

    # optionally load trained weights
    model.load_state_dict(torch.load("artifacts/two_tower_final.pt", map_location=device))
    model.eval()  # set to evaluation mode

    # --- load data ---
    user_df = pd.read_csv("data/user_post_tags.csv")  # columns: user_id, tag
    question_df = pd.read_csv("data/questions.csv")   # columns: question_id, tag

    user_dataset = UserDataset(user_df, vocab)
    question_dataset = QuestionDataset(question_df, vocab)

    user_loader = DataLoader(user_dataset, batch_size=64)
    question_loader = DataLoader(question_dataset, batch_size=64)

    # --- encode embeddings ---
    user_vecs, user_ids = encode_users(model, user_loader, device)
    question_vecs, question_ids = encode_questions(model, question_loader, device)

    # --- example: top-k questions for first user ---
    topK_questions = recommend(user_vecs[0], question_vecs, question_ids, topk=topk)
    print(f"Top-5 recommended questions for user {user_ids[0]}:")
    print(topK_questions)

if __name__ == "__main__":
    main()
