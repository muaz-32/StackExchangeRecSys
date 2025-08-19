import torch
import torch.nn.functional as F

def bce_loss(sim_pos, sim_neg):
    """
    sim_pos: (batch,) similarities for positive pairs
    sim_neg: (batch,) similarities for negative pairs
    """
    pos_labels = torch.ones_like(sim_pos)
    neg_labels = torch.zeros_like(sim_neg)

    # BCE loss on both positives and negatives
    loss_pos = F.binary_cross_entropy_with_logits(sim_pos, pos_labels)
    loss_neg = F.binary_cross_entropy_with_logits(sim_neg, neg_labels)

    return (loss_pos + loss_neg) / 2
