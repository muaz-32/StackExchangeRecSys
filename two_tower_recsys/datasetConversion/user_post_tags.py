import csv
from collections import defaultdict

ROOT_DIR = '../../output/stackoverflow'

questions_file = f'{ROOT_DIR}/dump/users.questions.table.csv'
answers_file = f'{ROOT_DIR}/dump/users.answers.table.csv'
comments_file = f'{ROOT_DIR}/dump/users.comments.table.csv'
output_file = f'{ROOT_DIR}/convertedDataset/user_post_tags.csv'

with open(output_file, 'w', newline='') as outfile:
    writer = csv.writer(outfile)
    writer.writerow(['user_id', 'tag', 'source'])
    with open(questions_file, newline='') as csvfile:
        reader = csv.reader(csvfile)
        questions = defaultdict(lambda: {'tags': set()})
        next(reader, None)  # Skip header
        for row in reader:
            user_id = row[0]
            tag = row[7]
            if user_id and tag:
                questions[user_id]['tags'].add(tag)
    for user_id, data in questions.items():
        for tag in sorted(data['tags']):
            writer.writerow([user_id, tag, 'own_q'])
    with open(answers_file, newline='') as csvfile:
        reader = csv.reader(csvfile)
        answers = defaultdict(lambda: {'tags': set(), 'source': 'answered'})
        next(reader, None)
        for row in reader:
            user_id = row[0]
            is_accepted = row[3] == "true"
            answered_tag = row[8]
            if user_id and answered_tag:
                answers[user_id]['tags'].add(answered_tag)
                if is_accepted:
                    answers[user_id]['source'] = 'accepted'
        for user_id, data in answers.items():
            for tag in sorted(data['tags']):
                writer.writerow([user_id, tag, data['source']])
    with open(comments_file, newline='') as csvfile:
        reader = csv.reader(csvfile)
        comments = defaultdict(lambda: {'tags': set()})
        next(reader, None)
        for row in reader:
            user_id = row[0]
            comment_tag = row[4]
            if user_id and comment_tag:
                comments[user_id]['tags'].add(comment_tag)
        for user_id, data in comments.items():
            for tag in sorted(data['tags']):
                writer.writerow([user_id, tag, 'commented'])
