import pandas as pd
from collections import defaultdict
from src.utils.io import resolve, read_csv
from src.data.vocab import TagVocab, PAD, UNK
from src.data.datasets import UserQuestionPairs
from src.data.loaders import make_loader
from config import DataConfig, TrainConfig

DC, TC = DataConfig(), TrainConfig()

def load_csv(name: str) -> pd.DataFrame:
    """Helper to load a CSV file from the data directory."""
    return read_csv(resolve(DC.data_dir, getattr(DC, name)))

def build_tag_vocab() -> TagVocab:
    """Builds the tag vocabulary from user and question tags."""
    user_tags = load_csv("user_tags_csv")
    questions = load_csv("questions_csv")
    q_tag_rows = questions["tags"].dropna().apply(lambda s: str(s).split(DC.tag_delim)).tolist()
    u_tag_rows = user_tags["tag"].astype(str).tolist()
    all_tags_flat = [t for row in q_tag_rows for t in row] + u_tag_rows
    return TagVocab.build(all_tags_flat, min_freq=TC.min_tag_freq)

def build_qid_to_tags(questions: pd.DataFrame, vocab: TagVocab) -> dict:
    """Maps question IDs to encoded tag lists."""
    return {
        int(r["question_id"]): vocab.encode(str(r.get("tags", "")).split(DC.tag_delim))
        for _, r in questions.iterrows()
    }

def build_uid_to_tags(user_tags: pd.DataFrame, vocab: TagVocab) -> dict:
    """Maps user IDs to encoded tag lists."""
    user_tag_bag = defaultdict(list)
    for _, r in user_tags.iterrows():
        if pd.notna(r["user_id"]) and pd.notna(r["tag"]):
            user_tag_bag[int(r["user_id"])].append(str(r["tag"]))
    return {int(uid): vocab.encode(tags) for uid, tags in user_tag_bag.items()}

def get_pad_id(vocab: TagVocab):
    return vocab.stoi[PAD]

def get_train_dataset(vocab: TagVocab):
    """Returns the UserQuestionPairs dataset and pad_id."""
    users = load_csv("users_csv")
    questions = load_csv("questions_csv")
    answers = load_csv("answers_csv")
    user_tags = load_csv("user_tags_csv")

    qid_to_tags = build_qid_to_tags(questions, vocab)
    uid_to_tags = build_uid_to_tags(user_tags, vocab)

    ds = UserQuestionPairs(
        users=users,
        questions=questions,
        answers=answers,
        user_tag_map=uid_to_tags,
        q_tag_map=qid_to_tags,
        num_negatives=1,
        max_tags=TC.max_tags_per_example,
        seed=TC.seed,
    )

    return ds

def make_train_loader(vocab: TagVocab):
    """Creates the training data loader."""
    ds = get_train_dataset(vocab)
    pad_id = get_pad_id(vocab)
    print(f"Training dataset size: {len(ds)}")
    print(f"Vocabulary size: {len(vocab)}")
    print(f"Pad ID: {pad_id}")
    print(f"Number of users: {len(ds.user_tag_map)}")
    print(f"Number of questions: {len(ds.q_tag_map)}")
    print(f"Number of answers: {len(ds.answers)}")
    return make_loader(ds, batch_size=TC.batch_size, num_workers=TC.num_workers, pad_id=pad_id)