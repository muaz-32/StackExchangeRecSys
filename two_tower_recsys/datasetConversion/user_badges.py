import csv

ROOT_DIR = '../../output/stackoverflow'

input_file = f'{ROOT_DIR}/api/tag_based_badges.csv'
output_file = f'{ROOT_DIR}/convertedDataset/user_badges.csv'

with open(input_file, newline='') as infile, open(output_file, 'w', newline='') as outfile:
    reader = csv.reader(infile)
    writer = csv.writer(outfile)
    writer.writerow(['user_id', 'tag', 'badge_rank (bronze/silver/gold)', 'count'])
    next(reader, None)  # Skip header
    for row in reader:
        user_id = row[0]
        tag = row[1]
        badge_rank = row[2]
        count = row[3]
        if user_id and tag and badge_rank and count:
            writer.writerow([user_id, tag, badge_rank, count])
    print(f"Converted user badges data saved to {output_file}")
    print(f"Total records processed: {sum(1 for _ in reader)}")
    print(f"Output file: {output_file}")