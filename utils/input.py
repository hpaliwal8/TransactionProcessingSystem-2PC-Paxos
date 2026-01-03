import csv
from collections import defaultdict

def parse_transaction(trans_str):
    """Parse a transaction string like '(A, C, 3)' into components"""
    if not trans_str or trans_str.strip() == '':
        return None
    
    trans_str = trans_str.strip()
    
    # Remove parentheses
    if trans_str == "LF":
        return trans_str
    
    if trans_str.startswith('(') and trans_str.endswith(')'):
        trans_str = trans_str[1:-1]
    
    parts = [x.strip() for x in trans_str.split(',')]
    if len(parts) == 3:
        sender, receiver, amount = parts
        try:
            return {'sender': sender, 'receiver': receiver, 'amount': int(amount)}
        except ValueError:
            return None
    return None

def parse_live_nodes(nodes_str):
    """Parse live nodes string like '[n1, n2, n3, n4, n5]' into a list"""
    if not nodes_str or nodes_str.strip() == '':
        return []
    
    nodes_str = nodes_str.strip()
    
    # Remove brackets
    if nodes_str.startswith('[') and nodes_str.endswith(']'):
        nodes_str = nodes_str[1:-1]
    
    if not nodes_str:
        return []
    
    nodes = [x.strip() for x in nodes_str.split(',') if x.strip()]
    return nodes

def custom_csv_parse(line):
    """Custom parser that handles the specific CSV format with transactions and live nodes"""
    line = line.strip()
    if not line:
        return []
    
    parts = []
    current_part = ""
    paren_count = 0
    bracket_count = 0
    
    i = 0
    while i < len(line):
        char = line[i]
        
        if char == '(':
            paren_count += 1
            current_part += char
        elif char == ')':
            paren_count -= 1
            current_part += char
        elif char == '[':
            bracket_count += 1
            current_part += char
        elif char == ']':
            bracket_count -= 1
            current_part += char
        elif char == ',' and paren_count == 0 and bracket_count == 0:
            # This is a field separator, not part of transaction or live nodes
            parts.append(current_part.strip())
            current_part = ""
        else:
            current_part += char
        
        i += 1
    
    # Add the last part
    if current_part.strip():
        parts.append(current_part.strip())
    
    return parts

def extract_test_data(csv_file_path):
    """
    Extract test data from CSV file using custom parser for proper field separation
    
    Returns:
        dict: Dictionary with set numbers as keys, each containing:
              - 'transactions': list of transaction dictionaries
              - 'live_nodes': list of active node names
    """
    data = defaultdict(lambda: {'transactions': [], 'live_nodes': []})
    current_set = None
    
    try:
        with open(csv_file_path, 'r', encoding='utf-8') as csvfile:
            lines = csvfile.readlines()
            
            # Skip header
            if lines:
                for line in lines[1:]:
                    if not line.strip():
                        continue
                    
                    # Use custom parser
                    row = custom_csv_parse(line)
                    
                    # Ensure we have at least 3 columns
                    while len(row) < 3:
                        row.append('')
                    
                    set_num_str, transaction_str, live_nodes_str = row[0], row[1], row[2]
                    
                    # Process set number
                    if set_num_str and set_num_str.strip():
                        try:
                            current_set = int(set_num_str.strip())
                        except ValueError:
                            pass
                    
                    # Process transaction
                    if transaction_str and transaction_str.strip():
                        transaction = parse_transaction(transaction_str)
                        if transaction and current_set is not None:
                            data[current_set]['transactions'].append(transaction)
                    
                    # Process live nodes
                    if live_nodes_str and live_nodes_str.strip():
                        live_nodes = parse_live_nodes(live_nodes_str)
                        if live_nodes and current_set is not None:
                            data[current_set]['live_nodes'] = live_nodes
                            
    except FileNotFoundError:
        print(f"Error: File '{csv_file_path}' not found")
        return {}
    except Exception as e:
        print(f"Error reading CSV file: {e}")
        return {}
    
    return dict(data)

# Extract data from your CSV file
test_data = extract_test_data('./testcases.csv')
