#!/bin/sh
# Minimal Maven Wrapper for macOS

MAVEN_VERSION="3.9.6"
MAVEN_DIR="$HOME/.m2/wrapper/apache-maven-$MAVEN_VERSION"

if [ ! -d "$MAVEN_DIR" ]; then
  echo "---------------------------------------------------------"
  echo "Maven không tồn tại trên hệ thống."
  echo "Đang tải Apache Maven $MAVEN_VERSION về thư mục local..."
  echo "---------------------------------------------------------"
  
  mkdir -p "$HOME/.m2/wrapper"
  
  # Download Maven zip
  curl -L -o "/tmp/maven.zip" "https://archive.apache.org/dist/maven/maven-3/$MAVEN_VERSION/binaries/apache-maven-$MAVEN_VERSION-bin.zip"
  
  if [ $? -ne 0 ]; then
    echo "Lỗi: Không thể tải xuống Maven. Vui lòng kiểm tra kết nối mạng."
    exit 1
  fi
  
  # Extract zip
  unzip -q "/tmp/maven.zip" -d "$HOME/.m2/wrapper"
  rm "/tmp/maven.zip"
  
  echo "Cài đặt Maven thành công!"
fi

# Run the maven binary
exec "$MAVEN_DIR/bin/mvn" "$@"
