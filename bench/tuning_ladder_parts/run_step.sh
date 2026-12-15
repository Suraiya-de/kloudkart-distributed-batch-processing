# The `run` function of tuning_ladder.sh: one full rebuild with a given profile, logged, then a stage report.
run() {  # step-name profile [extra args...]
  local step=$1 profile=$2; shift 2  # name and profile of this step; the rest are extra rebuild arguments
  echo "=== $step (profile=$profile $*)"  # announce the step
  local t0=$(date +%s)  # start time in seconds
  $SUBMIT /home/jovyan/work/jobs/rebuild.py --profile "$profile" "$@" > "evidence/logs/tuning_$step.log" 2>&1  # run the rebuild, log everything
  local code=$? t1=$(date +%s)  # exit code of the rebuild and the end time
  local app=$(python3 -c "import json,glob,os; f=max(glob.glob('evidence/runs/bench/*.json'), key=os.path.getmtime); print(json.load(open(f))['spark_app_id'])")  # app id from the newest run record
  local rec="{\"step\": \"$step\", \"data\": \"$DATA\", \"profile\": \"$profile\", \"args\": \"$*\", \"exit\": $code, \"wall_s\": $((t1 - t0)), \"app\": \"$app\"}"  # result as one JSON line
  echo "$rec" | tee -a evidence/tuning/ladder.jsonl  # print it and append it to the results file
  [ -n "$app" ] && python3 bench/stage_report.py "$app" --label "tuning-$step" > /dev/null 2>&1  # stage report for this run, if an app id was found
}
