[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/0ek2UV58)

To run:
need to run each server in its own folder, DO NOT RUN IN THE SAME FOLDER, all servers store data in the directory that they are started in

run `make` from root dir
then in a separate dir for name server, run `sudo ../name_server/ns_main`
then in separate dir's, run (ss_1 & ss_2)
`sudo ../storage_server/ss_main --client-port 7300 --control-port 7301`
`sudo ../storage_server/ss_main --client-port 7301 --control-port 7302`

** WITH DIFFERENT PORTS FOR EACH, DO NOT RE-USE THE SAME PORT**

run client from different dir as well.


NS_LOG_PERSISTENT env variable for persistent NS logs
SS_LOF_PERSISTENT for ss

-- prevent multiple logins to the same user
-- write is failing for some reason