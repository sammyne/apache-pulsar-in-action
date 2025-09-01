#!/bin/bash

# 参考文献：https://pulsar.apache.org/docs/4.0.x/standalone-docker/

name=pulsar

case "$1" in
  admin)
    shift
    docker exec -it $name bin/pulsar-admin $@
  ;;

  client)
    shift
    docker exec -it $name bin/pulsar-client $@
  ;;

  down)
    docker stop $name
  ;;

  up)
    docker run -td --rm --name $name apachepulsar/pulsar:2.11.4 bin/pulsar standalone
  ;;

  *)
    echo "未知命令 :("
    exit 1
  ;;
esac

