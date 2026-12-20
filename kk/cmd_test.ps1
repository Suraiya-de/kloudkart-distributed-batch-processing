# Commands that install test dependencies into .pylibs and run the unit tests inside the Spark container.

# .SYNOPSIS
# Runs the typed command if it is a test or dependency command (test, test-deps, baseline-deps) and marks it handled.
function Invoke-KkTest {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "test-deps" {  # install pytest once
            Invoke-Compose @("exec", "-T", "spark", "pip", "install", "-q",  # pip inside the Spark container
                             "--target", "/home/jovyan/work/.pylibs",  # into the git-ignored .pylibs folder
                             "-r", "/home/jovyan/work/requirements/test.txt")  # the pinned version lives in this file
            $script:Handled = $true  # marks the command as handled
        }  # end of test-deps
        "baseline-deps" {  # install DuckDB for the single-machine baseline
            Invoke-Compose @("exec", "-T", "spark", "pip", "install", "-q",  # pip inside the Spark container
                             "--target", "/home/jovyan/work/.pylibs",  # into the git-ignored .pylibs folder
                             "-r", "/home/jovyan/work/requirements/baseline.txt")  # the pinned version lives in this file
            $script:Handled = $true  # marks the command as handled
        }  # end of baseline-deps
        "test" {  # run the unit tests
            Invoke-Compose @("exec", "-T", "-w", "/home/jovyan/work", "spark", "bash", "-c",  # bash in the work folder
                'PYTHONPATH=/home/jovyan/work/.pylibs:$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip) python -m pytest -q -p no:cacheprovider tests')  # pytest
            $script:Handled = $true  # marks the command as handled
        }  # end of test
    }  # end of the switch
}  # end of Invoke-KkTest
