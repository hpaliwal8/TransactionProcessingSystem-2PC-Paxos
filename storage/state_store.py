"""
Database abstraction layer for Paxos state and account management.
Supports PostgreSQL with connection pooling and 2PC capabilities.
"""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Tuple, Any
import json


class StateStore(ABC):
    """
    Abstract interface for state storage.
    Allows swapping between different database backends.
    """

    # Account Management
    @abstractmethod
    def initialize_accounts(self, account_range: Tuple[int, int], initial_balance: int = 10):
        """
        Initialize accounts in the given range with initial balance.

        Args:
            account_range: (start_id, end_id) inclusive
            initial_balance: Starting balance for each account
        """
        pass

    @abstractmethod
    def get_balance(self, account_id: int) -> Optional[int]:
        """
        Get balance for a specific account.

        Args:
            account_id: Account identifier

        Returns:
            Balance or None if account doesn't exist
        """
        pass

    @abstractmethod
    def get_balances(self, account_ids: List[int]) -> Dict[int, int]:
        """
        Get balances for multiple accounts (batch operation).

        Args:
            account_ids: List of account identifiers

        Returns:
            Dictionary mapping account_id -> balance
        """
        pass

    @abstractmethod
    def update_balance(self, account_id: int, new_balance: int) -> bool:
        """
        Update balance for a specific account.

        Args:
            account_id: Account identifier
            new_balance: New balance value

        Returns:
            True if successful, False otherwise
        """
        pass

    @abstractmethod
    def transfer(self, sender_id: int, receiver_id: int, amount: int) -> Tuple[bool, str]:
        """
        Execute atomic transfer between two accounts.

        Args:
            sender_id: Sender account ID
            receiver_id: Receiver account ID
            amount: Amount to transfer

        Returns:
            (success: bool, message: str)
        """
        pass

    @abstractmethod
    def get_all_modified_balances(self) -> Dict[int, int]:
        """
        Get all accounts that have been modified (balance != 10).
        Used for PrintDB function.

        Returns:
            Dictionary mapping account_id -> balance
        """
        pass

    # Paxos State Management
    @abstractmethod
    def save_paxos_state(self, state: Dict[str, Any]) -> bool:
        """
        Save Paxos state (ballot, sequence number, etc.).

        Args:
            state: Dictionary containing Paxos state

        Returns:
            True if successful
        """
        pass

    @abstractmethod
    def load_paxos_state(self) -> Optional[Dict[str, Any]]:
        """
        Load Paxos state from storage.

        Returns:
            Dictionary containing Paxos state or None
        """
        pass

    @abstractmethod
    def save_log_entry(self, sequence_number: int, ballot_term: int, ballot_node: int,
                      request_data: str, status: str, phase: str = "") -> bool:
        """
        Save a Paxos log entry.

        Args:
            sequence_number: Sequence number of this entry
            ballot_term: Ballot term ID
            ballot_node: Ballot node ID
            request_data: JSON-encoded request data
            status: Entry status (ACCEPTED, COMMITTED, EXECUTED)
            phase: 2PC phase (P, C, A, or empty for intra-shard)

        Returns:
            True if successful
        """
        pass

    @abstractmethod
    def get_log_entry(self, sequence_number: int) -> Optional[Dict[str, Any]]:
        """
        Get a specific log entry.

        Args:
            sequence_number: Sequence number to retrieve

        Returns:
            Dictionary containing log entry or None
        """
        pass

    @abstractmethod
    def get_log_entries_range(self, start_seq: int, end_seq: int) -> List[Dict[str, Any]]:
        """
        Get log entries in a range.

        Args:
            start_seq: Starting sequence number (inclusive)
            end_seq: Ending sequence number (inclusive)

        Returns:
            List of log entry dictionaries
        """
        pass

    @abstractmethod
    def get_all_log_entries(self) -> List[Dict[str, Any]]:
        """
        Get all log entries (for debugging/inspection).

        Returns:
            List of all log entries
        """
        pass

    # Checkpoint Management
    @abstractmethod
    def save_checkpoint(self, sequence_number: int, account_balances: Dict[int, int],
                       ballot_term: int, ballot_node: int) -> bool:
        """
        Save a checkpoint.

        Args:
            sequence_number: Sequence number of checkpoint
            account_balances: Complete account state
            ballot_term: Ballot term when checkpoint created
            ballot_node: Ballot node when checkpoint created

        Returns:
            True if successful
        """
        pass

    @abstractmethod
    def get_latest_checkpoint(self) -> Optional[Dict[str, Any]]:
        """
        Get the most recent checkpoint.

        Returns:
            Dictionary containing checkpoint data or None
        """
        pass

    # System Management
    @abstractmethod
    def clear_all_data(self):
        """
        Clear all data (for test set resets).
        Resets accounts to initial state, clears logs, checkpoints, etc.
        """
        pass

    @abstractmethod
    def close(self):
        """
        Close database connections and cleanup.
        """
        pass


class InMemoryStore(StateStore):
    def __init__(self):
        self.accounts = {}
        self.paxos_state = {}
        self.log_entries = {}
        self.checkpoints = []

    def initialize_accounts(self, account_range: Tuple[int, int], initial_balance: int = 10):
        start_id, end_id = account_range
        for account_id in range(start_id, end_id + 1):
            self.accounts[account_id] = initial_balance

    def get_balance(self, account_id: int) -> Optional[int]:
        return self.accounts.get(account_id)

    def get_balances(self, account_ids: List[int]) -> Dict[int, int]:
        return {aid: self.accounts.get(aid, 0) for aid in account_ids if aid in self.accounts}

    def update_balance(self, account_id: int, new_balance: int) -> bool:
        if account_id in self.accounts:
            self.accounts[account_id] = new_balance
            return True
        return False

    def transfer(self, sender_id: int, receiver_id: int, amount: int) -> Tuple[bool, str]:
        if sender_id not in self.accounts or receiver_id not in self.accounts:
            return False, "Account not found"

        if self.accounts[sender_id] < amount:
            return False, "Insufficient balance"

        self.accounts[sender_id] -= amount
        self.accounts[receiver_id] += amount
        return True, "Success"

    def get_all_modified_balances(self) -> Dict[int, int]:
        return {aid: bal for aid, bal in self.accounts.items() if bal != 10}

    def save_paxos_state(self, state: Dict[str, Any]) -> bool:
        self.paxos_state.update(state)
        return True

    def load_paxos_state(self) -> Optional[Dict[str, Any]]:
        return self.paxos_state if self.paxos_state else None

    def save_log_entry(self, sequence_number: int, ballot_term: int, ballot_node: int,
                      request_data: str, status: str, phase: str = "") -> bool:
        self.log_entries[sequence_number] = {
            'sequence_number': sequence_number,
            'ballot_term': ballot_term,
            'ballot_node': ballot_node,
            'request_data': request_data,
            'status': status,
            'phase': phase
        }
        return True

    def get_log_entry(self, sequence_number: int) -> Optional[Dict[str, Any]]:
        return self.log_entries.get(sequence_number)

    def get_log_entries_range(self, start_seq: int, end_seq: int) -> List[Dict[str, Any]]:
        return [entry for seq, entry in self.log_entries.items()
                if start_seq <= seq <= end_seq]

    def get_all_log_entries(self) -> List[Dict[str, Any]]:
        return list(self.log_entries.values())

    def save_checkpoint(self, sequence_number: int, account_balances: Dict[int, int],
                       ballot_term: int, ballot_node: int) -> bool:
        checkpoint = {
            'sequence_number': sequence_number,
            'account_balances': account_balances.copy(),
            'ballot_term': ballot_term,
            'ballot_node': ballot_node
        }
        self.checkpoints.append(checkpoint)
        return True

    def get_latest_checkpoint(self) -> Optional[Dict[str, Any]]:
        return self.checkpoints[-1] if self.checkpoints else None

    def clear_all_data(self):
        self.accounts.clear()
        self.paxos_state.clear()
        self.log_entries.clear()
        self.checkpoints.clear()

    def close(self):
        pass
