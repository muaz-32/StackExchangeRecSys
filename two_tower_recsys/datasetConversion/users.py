import csv

ROOT_DIR = '../../output/stackoverflow'
input_file = f'{ROOT_DIR}/involved_users.csv'
output_file = f'{ROOT_DIR}/convertedDataset/users.csv'

user_ids = []

with open(input_file, newline='') as csvfile:
    reader = csv.reader(csvfile)
    next(reader, None)  # Skip header
    for row in reader:
        user_id = row[0]
        if user_id:
            user_ids.append(user_id)

with open(output_file, 'w', newline='') as csvfile:
    writer = csv.writer(csvfile)
    writer.writerow(['user_id'])
    for user_id in user_ids:
        writer.writerow([user_id])