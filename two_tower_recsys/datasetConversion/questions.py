import csv
from collections import defaultdict

ROOT_DIR = '../../output/stackoverflow'
input_file = f'{ROOT_DIR}/dump/users.questions.table.csv'
output_file = f'{ROOT_DIR}/convertedDataset/questions.csv'

questions = defaultdict(lambda: {'tags': set(), 'created_at': None})

with open(input_file, newline='') as csvfile:
    reader = csv.reader(csvfile)
    next(reader, None)  # Skip header
    for row in reader:
        question_id = row[1]
        tag = row[7]
        created_at = row[3]
        if question_id:
            questions[question_id]['tags'].add(tag)
            if questions[question_id]['created_at'] is None:
                questions[question_id]['created_at'] = created_at

with open(output_file, 'w', newline='') as csvfile:
    writer = csv.writer(csvfile)
    writer.writerow(['question_id', 'tags', 'created_at'])
    for qid, data in questions.items():
        tags = '|'.join(sorted(data['tags']))
        writer.writerow([qid, tags, data['created_at']])