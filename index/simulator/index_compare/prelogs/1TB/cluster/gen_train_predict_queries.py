import os

directory = "./"
files = os.listdir(directory)
for file in files:
    if ".workload" not in file:
        continue
    file_path = directory + file
    train_path = directory + "with_predict/train/" + file
    predict_path = directory + "with_predict/predict/" + file
    train_f = open(train_path, "w+")
    predict_f = open(predict_path, "w+")
    print(file_path)
    with open(file_path, 'r+', encoding='utf-8') as f_a:
        lines = f_a.readlines()
    header = lines[0]

    train_f.write(header)
    predict_f.write(header)

    data_lines = lines[1:]
    total_lines = len(data_lines)
    for i in range(0, total_lines, 50):
        chunk = data_lines[i:i + 50]
        chunk_length = len(chunk)

        # 写入文件B：当前块的前keep_lines行（或所有行如果不足keep_lines）
        b_lines = chunk[:45]
        train_f.writelines(b_lines)

        # 写入文件C：当前块的第keep_lines行到最后（如果有的话）
        if chunk_length > 45:
            c_lines = chunk[45:]
            predict_f.writelines(c_lines)