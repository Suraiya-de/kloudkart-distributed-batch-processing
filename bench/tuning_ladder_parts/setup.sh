# Setup for tuning_ladder.sh: the docker commands, the output folders and the packaged job code.
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"  # compose command prefix
SUBMIT="$COMPOSE exec -T -e KK_DATA_ROOT=/home/jovyan/data/$DATA -e KK_ENV=bench spark spark-submit"  # spark-submit in the bench environment
SUBMIT="$SUBMIT --driver-java-options -Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties"  # quiet driver logging
SUBMIT="$SUBMIT --py-files /home/jovyan/work/dist/kloudkart.zip"  # ship the packaged kloudkart code with the job
mkdir -p evidence/tuning evidence/logs  # folders for the results file and the per-step logs
make package >/dev/null  # rebuild dist/kloudkart.zip so every step runs the current code
