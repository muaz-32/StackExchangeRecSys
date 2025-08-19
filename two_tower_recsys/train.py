import torch
from torch.optim import Adam
from tqdm import tqdm

from config import TrainConfig
from prepare_data import build_tag_vocab, make_train_loader
from src.model.two_tower import TwoTower
from src.data.vocab import PAD
from src.train.losses import bce_loss


def train_one_epoch(model, loader, optimizer, device):
    model.train()
    total_loss = 0

    for batch in tqdm(loader, desc="Training"):
        u_tags = batch["u_tags"].to(device)
        qpos_tags = batch["qpos_tags"].to(device)
        qneg_tags = batch["qneg_tags"].to(device)

        # Forward pass
        sim_pos, u_vec, qpos_vec = model(u_tags, qpos_tags)
        sim_neg, _, qneg_vec = model(u_tags, qneg_tags)

        # Compute loss
        loss = bce_loss(sim_pos, sim_neg)

        # Backprop
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()

        total_loss += loss.item()

    avg_loss = total_loss / len(loader)
    return avg_loss

def train(model, loader, optimizer, device, epochs):
    for epoch in range(epochs):
        avg_loss = train_one_epoch(model, loader, optimizer, device)
        tqdm.write(f"Epoch {epoch+1}: Average loss = {avg_loss:.4f}")
        # Optional: save checkpoint each epoch
        torch.save(model.state_dict(), f"artifacts/two_tower_epoch{epoch+1}.pt")


def main():
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    # Load vocabulary and create data loader
    vocab = build_tag_vocab()
    train_loader = make_train_loader(vocab)

    model = TwoTower(
        vocab_size=len(vocab),
        emb_dim=64,
        hidden_dim=128,
        pad_id=vocab.stoi[PAD],
    ).to(device)

    optimizer = Adam(model.parameters(), lr=1e-3)

    # Adjust the number of epochs as needed
    EPOCHS = TrainConfig().epochs

    train(model, train_loader, optimizer, device, epochs=EPOCHS)
    # Save the final model
    torch.save(model.state_dict(), "artifacts/two_tower_final.pt")


if __name__ == "__main__":
    main()
