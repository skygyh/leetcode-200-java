def letter_combinations(digits: str) -> list[str]:
    if not digits:
        return []
 
    mapping = {
        "2": "abc", "3": "def", "4": "ghi", "5": "jkl",
        "6": "mno", "7": "pqrs", "8": "tuv", "9": "wxyz",
    }
    result = []
 
    def backtrack(index: int, path: list[str]):
        if index == len(digits):
            result.append("".join(path))
            return
        letters = mapping.get(digits[index], "")
        for letter in letters:
            path.append(letter)
            backtrack(index + 1, path)
            path.pop()
 
    backtrack(0, [])
    return result
 
 
if __name__ == "__main__":
    user_input = input("Enter digits (2-9): ").strip()
    combinations = letter_combinations(user_input)
    print("\nLetter combinations:")
    for combo in combinations:
        print(combo)
