Given.

The input is a large text file, where each line is a Number. String
For example:
415. Apple
30432. Something something something
1. Apple
32. Cherry is the best
2. Banana is yellow

Task description.

Both parts can be repeated within the file. You need to get another file as output, where all
the lines are sorted. Sorting criteria: String part is compared first, if it matches then
Number.
Those in the example above, it should be:

1. Apple
415. Apple
2. Banana is yellow
32. Cherry is the best
30432. Something something something

You need to write two programs:
1. A utility for creating a test file of a given size. The result of the work should be a text file
of the type described above. There must be some number of lines with the same String
part.
2. The actual sorter. An important point, the file can be very large. The size of ~100Gb will
be used for testing.
When evaluating the completed task, we will first look at the result (correctness of
generation / sorting and running time), and secondly, at how the candidate writes the code.
Programming language: C#.

Solution
--------

Three parts in `HugeFilesHandling`:

- `FileGeneratorUtility` creates a test file of a given size.
- `SorterUtility` sorts a file and can verify the result.
- `Sorting.Core` holds the logic of both; `Sorting.Tests` tests it.

## Usage

Requires the .NET 8 SDK. Run from the `HugeFilesHandling` directory.

```
dotnet run -c Release --project FileGeneratorUtility -- -f input.txt -size 10GB -p D:\Temp
dotnet run -c Release --project SorterUtility -- -in D:\Temp\input.txt -out D:\Temp\sorted.txt -verify
dotnet test -c Release
```

Generator options: `-seed <n>` (same seed, same file), `-strings <n>` (number of distinct String parts, default 10000).

Sorter options:

| Option | Meaning | Default |
|---|---|---|
| `-tmp <dir>` | directory for temporary files | next to the result |
| `-mem <size>` | memory budget, e.g. `8GB` | 60% of free RAM |
| `-workers <n>` | sorting threads | CPU count, at most 8 |
| `-merge-threads <n>` | merging threads | CPU count - 1, at most 8 |
| `-verify` | check order and content of the result | off |

Free disk space needed besides the input: about one input size for the temporary files and one for the result.

## Algorithm

External merge sort.

1. **Split.** One thread reads the input in large blocks; several workers sort them and save each as a sorted run.
   The pool of buffers is fixed, so memory does not grow with the file size.
2. **Merge.** All runs are merged with a loser tree (about log2(K) comparisons per line). Groups of runs are
   pre-merged on separate threads. If there are too many runs for one pass, intermediate passes are made.

Lines are never turned into .NET strings: parsing and comparison work directly on UTF-8 bytes, and each record keeps
the first 8 bytes of its upper-cased text to settle most comparisons quickly.

## Behaviour

- Text is sorted alphabetically ignoring case, then by number: `5. apple`, `9. Apple`, `3. banana`, `1. Zebra`.
  Lines equal in both (`7. apple`, `7. Apple`) are ordered by their bytes, so the result is deterministic.
- Letters are compared by the code point of their upper-case form, not by the rules of a particular language
  (`ё` goes after `я`, `é` after `z`). Bytes that are not valid UTF-8 go after all characters.
- An invalid line stops the sort and its byte offset is reported. Empty lines are dropped, a BOM is removed.
- The result is written to a temporary name and renamed only on success.

## Measurements

Intel Core i5-8600K (6 cores), 32 GB RAM, NVMe SSD, Windows 10, .NET 8.

10 GB file (410,016,584 lines):

| Stage | Time |
|---|---|
| Split into 40 runs | 1:30 |
| Merge | 0:36 |
| **Sort total** | **2:07** |
| Sort and verification | 2:44 |

Peak memory: 4.2 GB. Verification: sorted, same content as the input.

**100 GB has not been tested.** The 10 GB test fits in RAM, so the operating system file cache very likely made
it faster than a disk-bound run; do not extrapolate these times linearly.

## Known limitations

- A file that fits into a single chunk (up to 256 MB) is sorted on one thread.
