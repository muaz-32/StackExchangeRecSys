from dataclasses import dataclass

@dataclass
class DataConfig:
    data_dir: str = "data"
    users_csv: str = "users.csv"
    questions_csv: str = "questions.csv"
    answers_csv: str = "answers.csv"
    user_tags_csv: str = "user_post_tags.csv"
    user_badges_csv: str = "user_badges.csv"
    tag_delim: str = "|"      # <- change if needed
    time_col: str = "created_at"

@dataclass
class TrainConfig:
    seed: int = 42
    min_tag_freq: int = 2     # drop ultra-rare tags in vocab
    max_tags_per_example: int = 16
    num_workers: int = 4
    batch_size: int = 512
    epochs: int = 10
    embed_dim: int = 64
    hidden_dim: int = 128
