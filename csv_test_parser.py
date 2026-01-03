#!/usr/bin/env python3


import csv
import re
from typing import List, Dict, Any, Tuple
from dataclasses import dataclass


@dataclass
class Command:
    """Represents a single command in a test set."""
    command_type: str  # 'transaction', 'balance_query', 'fail', 'recover'
    data: Dict[str, Any]  # Varies by command type

    def __repr__(self):
        if self.command_type == 'transaction':
            consistency = self.data.get('consistency', 'linearizable')
            if consistency != 'linearizable':
                return f"Transaction({self.data['sender']} -> {self.data['receiver']}: {self.data['amount']}, {consistency})"
            return f"Transaction({self.data['sender']} -> {self.data['receiver']}: {self.data['amount']})"
        elif self.command_type == 'balance_query':
            consistency = self.data.get('consistency', 'linearizable')
            if consistency != 'linearizable':
                return f"BalanceQuery({self.data['account_id']}, {consistency})"
            return f"BalanceQuery({self.data['account_id']})"
        elif self.command_type == 'fail':
            return f"Fail(n{self.data['node_id']})"
        elif self.command_type == 'recover':
            return f"Recover(n{self.data['node_id']})"
        return f"Command({self.command_type})"


@dataclass
class TestSet:
    """Represents a complete test set with all commands and live nodes."""
    set_number: int
    commands: List[Command]
    live_nodes: List[int]  # Node IDs (e.g., [1, 2, 3, 4, 5, 7, 9])

    def __repr__(self):
        return f"TestSet {self.set_number}: {len(self.commands)} commands, live_nodes={self.live_nodes}"


class CSVTestParser:
    """Parser for test input CSV files."""

    def __init__(self, csv_file_path: str):
        self.csv_file_path = csv_file_path
        self.test_sets: List[TestSet] = []

    def parse(self) -> List[TestSet]:
        """Parse the CSV file and return list of TestSet objects."""
        with open(self.csv_file_path, 'r') as f:
            reader = csv.reader(f)

            # Skip header row
            next(reader)

            # Parse rows and group by set number
            current_set_number = None
            current_commands = []
            current_live_nodes = None

            for row in reader:
                # Skip empty rows
                if not row or all(cell.strip() == '' for cell in row):
                    continue

                set_num_str = row[0].strip()
                transaction_str = row[1].strip() if len(row) > 1 else ''
                live_nodes_str = row[2].strip() if len(row) > 2 else ''

                # Check if this is a new set
                if set_num_str:
                    # Save previous set if exists
                    if current_set_number is not None:
                        test_set = TestSet(
                            set_number=current_set_number,
                            commands=current_commands,
                            live_nodes=current_live_nodes
                        )
                        self.test_sets.append(test_set)

                    # Start new set
                    current_set_number = int(set_num_str)
                    current_commands = []
                    current_live_nodes = self._parse_live_nodes(live_nodes_str)

                # Parse transaction/command
                if transaction_str:
                    command = self._parse_command(transaction_str)
                    if command:
                        current_commands.append(command)

            # Save last set
            if current_set_number is not None:
                test_set = TestSet(
                    set_number=current_set_number,
                    commands=current_commands,
                    live_nodes=current_live_nodes
                )
                self.test_sets.append(test_set)

        return self.test_sets

    def _parse_command(self, command_str: str) -> Command:
        """Parse a single command string and return Command object."""
        command_str = command_str.strip()

        # Pattern 1: F(ni) - Fail node
        fail_match = re.match(r'F\(n(\d+)\)', command_str)
        if fail_match:
            node_id = int(fail_match.group(1))
            return Command(
                command_type='fail',
                data={'node_id': node_id}
            )

        # Pattern 2: R(ni) - Recover node
        recover_match = re.match(r'R\(n(\d+)\)', command_str)
        if recover_match:
            node_id = int(recover_match.group(1))
            return Command(
                command_type='recover',
                data={'node_id': node_id}
            )

        # Pattern 3a: (sender, receiver, amount, consistency) - Transaction with consistency level
        # Supports: linearizable, sequential, eventual, causal
        transaction_4tuple_match = re.match(r'\((\d+),\s*(\d+),\s*(\d+),\s*(\w+)\)', command_str)
        if transaction_4tuple_match:
            sender = int(transaction_4tuple_match.group(1))
            receiver = int(transaction_4tuple_match.group(2))
            amount = int(transaction_4tuple_match.group(3))
            consistency = transaction_4tuple_match.group(4).lower()
            # Validate consistency level
            if consistency not in ('linearizable', 'sequential', 'eventual', 'causal'):
                print(f"Warning: Unknown consistency level '{consistency}', defaulting to 'linearizable'")
                consistency = 'linearizable'
            return Command(
                command_type='transaction',
                data={
                    'sender': sender,
                    'receiver': receiver,
                    'amount': amount,
                    'consistency': consistency
                }
            )

        # Pattern 3b: (sender, receiver, amount) - Transaction (default: linearizable)
        transaction_match = re.match(r'\((\d+),\s*(\d+),\s*(\d+)\)', command_str)
        if transaction_match:
            sender = int(transaction_match.group(1))
            receiver = int(transaction_match.group(2))
            amount = int(transaction_match.group(3))
            return Command(
                command_type='transaction',
                data={
                    'sender': sender,
                    'receiver': receiver,
                    'amount': amount,
                    'consistency': 'linearizable'  # Default
                }
            )

        # Pattern 4a: (account_id, consistency) - Balance query with consistency level
        balance_consistency_match = re.match(r'\((\d+),\s*(\w+)\)', command_str)
        if balance_consistency_match:
            account_id = int(balance_consistency_match.group(1))
            consistency = balance_consistency_match.group(2).lower()
            if consistency not in ('linearizable', 'sequential', 'eventual', 'causal'):
                print(f"Warning: Unknown consistency level '{consistency}', defaulting to 'linearizable'")
                consistency = 'linearizable'
            return Command(
                command_type='balance_query',
                data={
                    'account_id': account_id,
                    'consistency': consistency
                }
            )

        # Pattern 4b: (account_id) - Balance query (default: linearizable)
        balance_match = re.match(r'\((\d+)\)', command_str)
        if balance_match:
            account_id = int(balance_match.group(1))
            return Command(
                command_type='balance_query',
                data={
                    'account_id': account_id,
                    'consistency': 'linearizable'  # Default
                }
            )

        # Unknown format
        print(f"Warning: Could not parse command: {command_str}")
        return None

    def _parse_live_nodes(self, live_nodes_str: str) -> List[int]:
        """Parse live nodes string like '[n1, n2, n3, n4, n5, n7, n9]'."""
        if not live_nodes_str:
            return []

        # Remove brackets and split by comma
        live_nodes_str = live_nodes_str.strip('[]')
        node_strs = live_nodes_str.split(',')

        node_ids = []
        for node_str in node_strs:
            node_str = node_str.strip()
            # Extract number from 'n1', 'n2', etc.
            match = re.match(r'n(\d+)', node_str)
            if match:
                node_ids.append(int(match.group(1)))

        return node_ids


def test_parser():
    """Test the CSV parser with sample data."""
    # Create sample CSV file
    sample_csv = """Set Number,Transactions,Live Nodes
1,"(21, 700, 2)","[n1, n2, n3, n4, n5, n7, n9]"
,"(100, 501, 8)",
,F(n3),
,"(3001, 4650, 2)",
,(7800),
,"(5003, 4001, 5)",
2,"(702, 4301, 2)","[n1, n3, n4, n5, n7, n9]"
,"(5301, 5302, 3)",
,R(n6),
,"(600, 6502, 6)",
"""

    # Write to temp file
    with open('/tmp/test_input.csv', 'w') as f:
        f.write(sample_csv)

    # Parse it
    parser = CSVTestParser('/tmp/test_input.csv')
    test_sets = parser.parse()

    # Print results
    print("=" * 60)
    print("CSV Test Parser - Results")
    print("=" * 60)

    for test_set in test_sets:
        print(f"\n{test_set}")
        print(f"Live Nodes: {test_set.live_nodes}")
        print(f"Commands:")
        for i, cmd in enumerate(test_set.commands, 1):
            print(f"  {i}. {cmd}")

    print("\n" + "=" * 60)


if __name__ == "__main__":
    test_parser()
