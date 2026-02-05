#!/bin/bash

# Configuration
REPO_NAME="liavna"
IMAGE_NAME="translator"
FULL_IMAGE_NAME="$REPO_NAME/$IMAGE_NAME"

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Function to get version
get_version() {
    read -p "Enter version tag [latest]: " VERSION
    VERSION=${VERSION:-latest}
    echo -e "${BLUE}Selected version: $VERSION${NC}"
}

# Function to build
build_image() {
    echo -e "${BLUE}🔨 Building Docker image: $FULL_IMAGE_NAME:$VERSION...${NC}"
    docker build -t "$FULL_IMAGE_NAME:$VERSION" .
    if [ $? -eq 0 ]; then
        echo -e "${GREEN}✅ Build successful!${NC}"
    else
        echo -e "${RED}❌ Build failed!${NC}"
        exit 1
    fi
}

# Function to push
push_image() {
    echo -e "${BLUE}⬆️  Pushing Docker image: $FULL_IMAGE_NAME:$VERSION...${NC}"
    docker push "$FULL_IMAGE_NAME:$VERSION"
    if [ $? -eq 0 ]; then
        echo -e "${GREEN}✅ Push successful!${NC}"
    else
        echo -e "${RED}❌ Push failed! Check your docker login.${NC}"
        exit 1
    fi
}

# Main Menu
echo "========================================"
echo "   🐳 Docker Build & Push Helper"
echo "   Image: $FULL_IMAGE_NAME"
echo "========================================"
echo "1) Build only"
echo "2) Push only"
echo "3) Build and Push"
echo "4) Exit"
echo "========================================"

read -p "Select an option [1-4]: " CHOICE

case $CHOICE in
    1)
        get_version
        build_image
        ;;
    2)
        get_version
        push_image
        ;;
    3)
        get_version
        build_image
        push_image
        ;;
    4)
        echo "Exiting..."
        exit 0
        ;;
    *)
        echo -e "${RED}Invalid option selected.${NC}"
        exit 1
        ;;
esac

echo -e "${GREEN}🎉 All tasks completed!${NC}"
