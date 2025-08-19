import csv

ROOT_DIR = '../../output/stackoverflow'

input_file = f'{ROOT_DIR}/dump/users.answers.table.csv'
output_file = f'{ROOT_DIR}/convertedDataset/answers.csv'

with open(input_file, 'r', encoding='utf-8') as infile, open(output_file, 'w', newline='', encoding='utf-8') as outfile:
    reader = csv.reader(infile)
    writer = csv.writer(outfile)
    # Write headers
    writer.writerow(['user_id', 'question_id', 'is_accepted', 'answer_time'])
    # Skip the header row in the input file
    next(reader, None)
    for row in reader:
        # Skip empty lines
        if not row or not row[0].strip():
            continue
        user_id = row[0]
        question_id = row[2]
        is_accepted = '1' if row[3].lower() == 'true' else '0'
        answer_time = row[4]
        writer.writerow([user_id, question_id, is_accepted, answer_time])