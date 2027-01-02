<!-- Give it a title such as "feat: add an experiment about skewed joins". Delete the parts that do not apply. -->

## Summary

<!-- What changes, and why. If it solves an issue, add "Closes #123". -->

## Test plan

- [ ] `task lint` passes
- [ ] `task test EXP=<name>` passes for each experiment that this changes
- [ ] The documentation is up to date, in English and Portuguese, or I need help with one of them

### For a bug

- [ ] I reproduced it before the fix, and it no longer happens

### For a new experiment

- [ ] On the default cluster, the Spark UI shows the problem, and shows that each solution fixes it
- [ ] `docker/config` has its rows for every size, and I said below which sizes I tried
- [ ] Its `README.md` only describes the symptoms, and `SOLUTION.md` has the cause and the numbers that I measured
- [ ] `setup.py` generates the same data on every run
- [ ] It is in the tables of `README.md` and `README.pt-br.md`

## Notes

<!-- Anything that the reviewer should know, such as limits, or decisions that you are not sure about. -->

<!-- markdownlint-disable-file MD041 -->
