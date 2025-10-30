#!/bin/bash

echo "🚀 Creating Lambda deployment packages..."

# Create deployment directory
mkdir -p lambda-packages
cd lambda-packages

# Copy dependencies
cp ../package.json .
cp ../package-lock.json .
echo "📦 Installing dependencies..."
npm install --production

# Function configurations
declare -a functions=("metrics" "distribution" "fund" "performance" "leverage" "metal" "msal" "pcf" "nav-history" "yield")

echo "📋 Creating packages for ${#functions[@]} functions..."

for func in "${functions[@]}"; do
  echo "  📁 Creating package for $func..."
  
  # Create temporary directory
  mkdir temp-$func
  cd temp-$func
  
  # Copy shared files
  cp -r ../node_modules .
  cp ../package.json .
  cp ../../shared.js .
  cp ../../secrets-helper.js .
  cp ../../lambda-$func.js index.js
  
  # Create zip file
  zip -r ../lambda-$func.zip . > /dev/null 2>&1
  
  # Clean up
  cd ..
  rm -rf temp-$func
  
  echo "  ✅ Created lambda-$func.zip ($(du -h lambda-$func.zip | cut -f1))"
done

echo ""
echo "🎉 All deployment packages created successfully!"
echo "📁 Files ready for upload:"
ls -la *.zip
echo ""
echo "🔗 Next steps:"
echo "1. Go to AWS Lambda Console"
echo "2. Create functions using the zip files above"
echo "3. Configure environment variables"
echo "4. Set up EventBridge schedules"
echo "5. Test your functions!"