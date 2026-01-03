"""
Checkpoint manager for Paxos state snapshots.
Handles checkpoint generation, persistence, and recovery.
"""

import json
import os
from typing import Dict, Optional
from datetime import datetime


class CheckpointManager:

    def __init__(self, node_data_dir: str, checkpoint_period: int = 10,
                 enable_log_trimming: bool = False):
        self.data_dir = node_data_dir
        self.checkpoint_period = checkpoint_period
        self.enable_log_trimming = enable_log_trimming

        self.checkpoint_file = os.path.join(node_data_dir, "checkpoint.json")
        self.checkpoint_history_dir = os.path.join(node_data_dir, "checkpoint_history")
        os.makedirs(self.checkpoint_history_dir, exist_ok=True)

        self.latest_checkpoint = None
        self.latest_checkpoint_seq = 0
        self.commits_since_checkpoint = 0

    def should_generate_checkpoint(self, commits_since_last: int) -> bool:
        return commits_since_last >= self.checkpoint_period

    def generate_checkpoint(self, sequence_number: int, account_balances: Dict,
                          ballot_term: int, ballot_node: int) -> Dict:
        checkpoint = {
            'sequence_number': sequence_number,
            'account_balances': account_balances,
            'ballot_number': {
                'term_id': ballot_term,
                'node_id': ballot_node
            },
            'timestamp': datetime.now().isoformat()
        }

        self.latest_checkpoint = checkpoint
        self.latest_checkpoint_seq = sequence_number
        self.commits_since_checkpoint = 0

        return checkpoint

    def save_checkpoint(self, checkpoint: Dict):
        sequence_number = checkpoint['sequence_number']

        # Save as latest checkpoint
        with open(self.checkpoint_file, 'w') as f:
            json.dump(checkpoint, f, indent=2)

        # Save to history
        history_file = os.path.join(
            self.checkpoint_history_dir,
            f"checkpoint_seq_{sequence_number}.json"
        )
        with open(history_file, 'w') as f:
            json.dump(checkpoint, f, indent=2)

    def load_latest_checkpoint(self) -> Optional[Dict]:
        if not os.path.exists(self.checkpoint_file):
            return None

        try:
            with open(self.checkpoint_file, 'r') as f:
                checkpoint = json.load(f)
                self.latest_checkpoint = checkpoint
                self.latest_checkpoint_seq = checkpoint['sequence_number']
                return checkpoint
        except Exception as e:
            print(f"Error loading checkpoint: {e}")
            return None

    def apply_checkpoint(self, checkpoint: Dict, state_store):
        # Restore account balances
        account_balances = checkpoint['account_balances']

        # If using database, update balances
        if hasattr(state_store, 'initialize_accounts'):
            # For database store
            for account_id, balance in account_balances.items():
                state_store.update_balance(int(account_id), balance)

        self.latest_checkpoint = checkpoint
        self.latest_checkpoint_seq = checkpoint['sequence_number']

    def get_checkpoint_sequence(self) -> int:
        return self.latest_checkpoint_seq

    def increment_commit_count(self):
        """Increment the commits since last checkpoint counter."""
        self.commits_since_checkpoint += 1

    def clear_checkpoints(self):
        """Clear all checkpoints (for test set reset)."""
        # Clear latest checkpoint file
        if os.path.exists(self.checkpoint_file):
            os.remove(self.checkpoint_file)

        # Clear history directory
        if os.path.exists(self.checkpoint_history_dir):
            for file in os.listdir(self.checkpoint_history_dir):
                os.remove(os.path.join(self.checkpoint_history_dir, file))

        self.latest_checkpoint = None
        self.latest_checkpoint_seq = 0
        self.commits_since_checkpoint = 0


# Example usage
if __name__ == '__main__':
    import tempfile

    # Create temporary directory for testing
    with tempfile.TemporaryDirectory() as tmpdir:
        print("Testing Checkpoint Manager...")

        cp_mgr = CheckpointManager(tmpdir, checkpoint_period=10)

        # Simulate account state
        balances = {1: 100, 2: 200, 3: 300}

        # Generate checkpoint
        print("\nGenerating checkpoint at sequence 10...")
        checkpoint = cp_mgr.generate_checkpoint(
            sequence_number=10,
            account_balances=balances,
            ballot_term=1,
            ballot_node=1
        )

        # Save checkpoint
        cp_mgr.save_checkpoint(checkpoint)
        print(f"Checkpoint saved: seq={checkpoint['sequence_number']}")

        # Load checkpoint
        print("\nLoading checkpoint...")
        loaded_cp = cp_mgr.load_latest_checkpoint()
        print(f"Loaded checkpoint: seq={loaded_cp['sequence_number']}")
        print(f"Account balances: {loaded_cp['account_balances']}")

        # Check if should generate next checkpoint
        cp_mgr.commits_since_checkpoint = 15
        should_gen = cp_mgr.should_generate_checkpoint(cp_mgr.commits_since_checkpoint)
        print(f"\nShould generate next checkpoint (15 commits): {should_gen}")

        print("\nCheckpoint Manager test complete!")
